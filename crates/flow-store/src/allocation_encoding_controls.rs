//! Independent successor-only controls, UNRUN at test-author freeze V2.
//! Toy carriers test representation and metering, NEVER native authentication.
use super::*;
use read_operation::{Operation, ReadValue};
use std::{cell::Cell, mem::size_of, time::Instant};

fn profile() -> OperationalProfile {
    flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap()
}

fn toy_body() -> Value {
    object!({"child":{"seal_id":"seal λ\n\\\""},"committed_sequence":"12",
        "toy_only":[null,true,123,"escaped\tλ"]})
}

fn paired(body: Value, limits: flow_model::Limits) -> ReadValue {
    let bytes = identity::canonical(&body, limits).unwrap();
    let mut digest = String::with_capacity(128);
    digest.push_str(&identity::blob_digest(&bytes));
    ReadValue::with_allocation_encoding(
        body,
        bytes.len(),
        std::sync::Arc::new(AllocationEncoding { digest, limits }),
    )
    .unwrap()
}

fn toy() -> ReadValue {
    paired(toy_body(), profile().limits)
}

fn key(id: &str) -> String {
    format!("expansion-child-membership:{id}")
}

fn prime(c: &Connection, id: &str, value: ReadValue) -> ReadValue {
    read_operation::memo_prepared(c, &key(id), || Ok(Some(value)))
        .unwrap()
        .unwrap()
}

fn reference(body: &Value, limits: flow_model::Limits) -> Value {
    let bytes = identity::canonical(body, limits).unwrap();
    object!({"seal_id":body["child"]["seal_id"],
        "allocation_sequence":body["committed_sequence"],
        "allocation_digest":identity::blob_digest(&bytes)})
}

// Independent success-path oracle. No hardcoded 154-byte fixture assumption.
fn warm_work(expected: &Value) -> usize {
    let fields = expected.as_object().unwrap();
    assert_eq!(fields.len(), 3);
    1 + 4
        + 1
        + fields
            .iter()
            .map(|(name, value)| name.len() + 1 + 1 + 2 * value.as_str().unwrap().len())
            .sum::<usize>()
}

// Allocation work excludes the already allocated/moved SQL String capacity.
// Retention separately includes that capacity, and the full body bytes.
fn metadata_allocation_work() -> usize {
    size_of::<AllocationEncoding>()
        .checked_add(2 * size_of::<usize>())
        .unwrap()
}

pub(in crate::workspace) fn fact_bytes_with_small_objects(
    envelope: &Value,
    path: &[&str],
    objects: usize,
    p: &OperationalProfile,
) -> Vec<u8> {
    fn write(
        out: &mut Vec<u8>,
        value: &Value,
        path: &[&str],
        objects: usize,
        p: &OperationalProfile,
    ) {
        if let Some((name, rest)) = path.split_first() {
            let fields = value.as_object().unwrap();
            assert!(fields.contains_key(*name));
            assert!(fields.keys().all(|key| key.is_ascii()));
            out.push(b'{');
            for (index, (key, value)) in fields.iter().enumerate() {
                if index != 0 {
                    out.push(b',');
                }
                serde_json::to_writer(&mut *out, key).unwrap();
                out.push(b':');
                if key == name {
                    write(out, value, rest, objects, p);
                } else {
                    out.extend_from_slice(&canonical(value, p).unwrap());
                }
            }
            out.push(b'}');
        } else {
            out.push(b'[');
            for index in 0..objects {
                if index != 0 {
                    out.push(b',');
                }
                out.extend_from_slice(b"{\"\":0}");
            }
            out.push(b']');
        }
    }
    let mut raw = Vec::new();
    write(&mut raw, envelope, path, objects, p);
    raw
}

enum RemainingFactShape {
    UnknownRoot,
    NestedRow,
}

#[test]
#[ignore = "requires a fresh owned genuine fixture and unchanged comparison profile"]
fn raw_allocation_envelope_keeps_original_parse_canonical_phase_errors() {
    check_raw_envelope_phase_errors(KIND);
    check_raw_envelope_phase_errors(SLOT_KIND);
}

fn check_raw_envelope_phase_errors(kind: &str) {
    let path = std::path::PathBuf::from(std::env::var("INDEPENDENT_NATIVE2_FIXTURE").unwrap());
    let p = flow_model::profile::parse(
        &std::fs::read(std::env::var("INDEPENDENT_NATIVE2_PROFILE").unwrap()).unwrap(),
        true,
    )
    .unwrap();
    let root = Root::open(&path, false).unwrap();
    let c = Connection::open(root.sqlite_path().unwrap()).unwrap();
    let (sequence, command, original): (i64, String, Vec<u8>) = c.query_row(
        "SELECT sequence,entity_id,canonical_body FROM facts WHERE kind=?1 ORDER BY sequence LIMIT 1", [kind],
        |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?)),
    ).unwrap();
    let whitespace = [b" ".as_slice(), &original].concat();
    let late_nodes = format!(
        " {{\"child\":{{\"row\":[{}]}}}}",
        vec!["0"; p.limits.nodes].join(",")
    )
    .into_bytes();
    let cases = [
        (
            "early_whitespace_late_duplicate",
            b" {\"child\":{},\"x\":0,\"x\":1}".to_vec(),
        ),
        (
            "early_whitespace_late_syntax",
            b" {\"child\":{},\"x\":[0,]}".to_vec(),
        ),
        ("early_whitespace_late_nodes", late_nodes),
        ("canonical_mismatch", whitespace),
        // Finish with successful phase3, clearing any unconsumed test expiry.
        ("valid", original),
    ];
    for (name, raw) in cases {
        assert!(raw.len() <= p.limits.bytes);
        c.execute(
            "UPDATE facts SET canonical_body=?1,body_digest=?2 WHERE sequence=?3",
            params![&raw, identity::blob_digest(&raw), sequence],
        )
        .unwrap();
        for phases in [None, Some(1), Some(2), Some(3)] {
            let mut errors = Vec::new();
            for raw_reader in [false, true] {
                let now = Instant::now();
                let started = if phases.is_some() {
                    now - std::time::Duration::from_millis(
                        p.limit("reader_lifetime_ms").unwrap() as u64
                    )
                    .saturating_sub(std::time::Duration::from_millis(500))
                } else {
                    now
                };
                let op = Operation::begin_at_root(&c, &p, &root, started).unwrap();
                read_operation::expire_after_native_phase(&c, phases.unwrap_or(usize::MAX));
                let result = if raw_reader {
                    if kind == SLOT_KIND {
                        allocation_envelope::Envelope::read_slot(&c, &p, sequence, &command)
                            .map(|_| ())
                    } else {
                        allocation_envelope::Envelope::read(&c, &p, sequence, &command).map(|_| ())
                    }
                } else {
                    file_outputs::read_fact(&c, &p, sequence, kind, &command).map(|_| ())
                };
                errors.push(op.finish(&c, result).err());
            }
            assert_eq!(errors[0], errors[1], "{name} expiry={phases:?}");
            if phases.is_none() {
                assert_eq!(
                    errors[0],
                    if name == "valid" {
                        None
                    } else {
                        Some(Error("CORRUPT_STORE"))
                    }
                );
            }
        }
    }
    eprintln!(
        "RAW_RECEIPT_PHASE_PARITY kind={kind} five_inputs four_expiry_positions original_and_raw"
    );
}

fn check_remaining_fact_shape(case: RemainingFactShape) {
    let path = std::path::PathBuf::from(std::env::var("INDEPENDENT_NATIVE2_FIXTURE").unwrap());
    let p = flow_model::profile::parse(
        &std::fs::read(std::env::var("INDEPENDENT_NATIVE2_PROFILE").unwrap()).unwrap(),
        true,
    )
    .unwrap();
    assert_eq!(p.limits.nodes, 200_000);
    assert_eq!(p.limits.bytes, 1_048_576);
    assert_eq!(p.limit("parser_memory_bytes").unwrap(), 67_108_864);
    let root = Root::open(&path, false).unwrap();
    let c = Connection::open(root.sqlite_path().unwrap()).unwrap();
    let (sequence, command, original): (i64, String, Vec<u8>) = c.query_row(
        "SELECT sequence,entity_id,canonical_body FROM facts WHERE kind=?1 ORDER BY sequence LIMIT 1", [KIND],
        |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?)),
    ).unwrap();
    let mut envelope = json::parse(&original, p.limits).unwrap();
    if matches!(case, RemainingFactShape::NestedRow) {
        let workflow = envelope["child"]["workflow_id"].as_str().unwrap();
        let writes = c.total_changes();
        let op = Operation::begin_at_root(&c, &p, &root, Instant::now()).unwrap();
        expansion_publication::take_membership_gate_probe();
        let result = expansion_publication::load_workflow_context(&c, &p, &root, workflow);
        op.finish(&c, result).unwrap();
        let probe = expansion_publication::take_membership_gate_probe();
        assert!(probe.raw_retained > 0);
        assert!(probe.copy_guard_checks > 0);
        assert!(
            probe.binding_walks > 0,
            "positive control proves binding-stage instrumentation is live"
        );
        assert_eq!(c.total_changes(), writes);
        eprintln!("GENUINE_COLD_PREFIX_POSITIVE gates={probe:?}");
    }
    let (label, location): (&str, &[&str]) = match case {
        RemainingFactShape::UnknownRoot => {
            envelope["aaa"] = Value::Array(Vec::new());
            ("unknown_root", &["aaa"])
        }
        RemainingFactShape::NestedRow => {
            envelope["child"]["row"] = Value::Array(Vec::new());
            ("nested_row", &["child", "row"])
        }
    };
    let fixed_nodes = shape(&envelope, 0).0;
    let objects = (p.limits.nodes - fixed_nodes) / 2;
    let raw = fact_bytes_with_small_objects(&envelope, location, objects, &p);
    assert!(raw.len() <= p.limits.bytes);
    // Encoding-only screening must accept these exact adversarial envelopes
    // without interpreting their domain fields. Native rejection below is still
    // the original reader, not a claim that screening repaired its allocation.
    assert_eq!(json::validate_canonical(&raw, p.limits), Ok(()));
    let raw_bytes = raw.len();
    c.execute(
        "UPDATE facts SET canonical_body=?1,body_digest=?2 WHERE sequence=?3",
        params![&raw, identity::blob_digest(&raw), sequence],
    )
    .unwrap();
    drop(raw);
    drop(envelope);
    drop(original);
    let writes = c.total_changes();
    let op = Operation::begin_at_root(&c, &p, &root, Instant::now()).unwrap();
    let parsed = file_outputs::read_fact(&c, &p, sequence, KIND, &command);
    let parsed = op.finish(&c, parsed).unwrap();
    let mut selected = &parsed;
    for name in location {
        selected = &selected[*name];
    }
    let items = selected.as_array().unwrap();
    assert_eq!(items.len(), objects);
    assert!(items.iter().all(|value| {
        value
            .as_object()
            .is_some_and(|map| map.len() == 1 && map.get("") == Some(&object!(0)))
    }));
    assert_eq!(shape(&parsed, 0).0, fixed_nodes + 2 * objects);
    eprintln!(
        "REMAINING_FACT_SHAPE location={label} objects={objects} fixed_nodes={fixed_nodes} raw_bytes={raw_bytes} array_capacity={} value_bytes={} parser_memory_bytes={}",
        items.capacity(),
        size_of::<Value>(),
        p.limit("parser_memory_bytes").unwrap()
    );
    drop(parsed);
    let op = Operation::begin_at_root(&c, &p, &root, Instant::now()).unwrap();
    file_outputs::take_fact_parse_count();
    allocation_envelope::take_materializations();
    let result = read_child_uncached(&c, &p, &command, None, None);
    assert_eq!(op.finish(&c, result).err(), Some(Error("CORRUPT_STORE")));
    assert_eq!(file_outputs::take_fact_parse_count(), 1);
    assert_eq!(
        allocation_envelope::take_materializations(),
        0,
        "original early corruption gate before compatibility decoding"
    );
    eprintln!("RAW_ALLOCATION_EARLY_REFUSAL location={label} compatibility_trees=0");
    assert_eq!(c.total_changes(), writes);

    if matches!(case, RemainingFactShape::NestedRow) {
        // A deliberately balanced *negative* must pass the early byte join and
        // still reach later independent slot authority. This records the exact
        // remaining compatibility limitation, not a qualified memory-safe path.
        let raw: Vec<u8> = c
            .query_row(
                "SELECT canonical_body FROM facts WHERE sequence=?1",
                [sequence],
                |row| row.get(0),
            )
            .unwrap();
        c.execute("UPDATE read_projection_versions SET body=?1,body_digest=?2 WHERE projection_name=?3 AND entity_key=?4 AND valid_from=?5",
            params![&raw,identity::blob_digest(&raw),PROJECTION,&command,sequence]).unwrap();
        drop(raw);
        let writes = c.total_changes();
        let op = Operation::begin_at_root(&c, &p, &root, Instant::now()).unwrap();
        allocation_envelope::take_materializations();
        let result = read_child_uncached(&c, &p, &command, None, None);
        assert_eq!(op.finish(&c, result).err(), Some(Error("CORRUPT_STORE")));
        assert_eq!(
            allocation_envelope::take_materializations(),
            0,
            "balanced fact/projection corruption now rejects before compatibility decoding"
        );
        assert_eq!(c.total_changes(), writes);
        eprintln!("RAW_ALLOCATION_BALANCED_NEGATIVE compatibility_trees=0 later_native_corruption");

        // Balance the independent slot copies too. This remains a deliberately
        // corrupt *receipt-only* fixture, not producer/Definition authorization.
        // It documents the explicit return compatibility boundary still open.
        let slot_sequence = sequence + 1;
        let slot_raw: Vec<u8> = c
            .query_row(
                "SELECT canonical_body FROM facts WHERE sequence=?1",
                [slot_sequence],
                |row| row.get(0),
            )
            .unwrap();
        let mut slot = json::parse(&slot_raw, p.limits).unwrap();
        let key = slot_key(&slot["child"], &p).unwrap();
        slot["child"]["row"] = Value::Array(Vec::new());
        let raw = fact_bytes_with_small_objects(&slot, &["child", "row"], objects, &p);
        let digest = identity::blob_digest(&raw);
        c.execute(
            "UPDATE facts SET canonical_body=?1,body_digest=?2 WHERE sequence=?3",
            params![&raw, &digest, slot_sequence],
        )
        .unwrap();
        c.execute("UPDATE read_projection_versions SET body=?1,body_digest=?2 WHERE projection_name=?3 AND entity_key=?4 AND valid_from=?5", params![&raw,&digest,SLOT,&key,slot_sequence]).unwrap();
        drop(raw);
        drop(slot);
        drop(slot_raw);
        let writes = c.total_changes();
        let op = Operation::begin_at_root(&c, &p, &root, Instant::now()).unwrap();
        allocation_envelope::take_materializations();
        let result = read_child_uncached(&c, &p, &command, None, None);
        let body = op.finish(&c, result).unwrap().unwrap();
        assert_eq!(body["child"]["row"].as_array().unwrap().len(), objects);
        assert_eq!(allocation_envelope::take_materializations(), 1);
        assert_eq!(c.total_changes(), writes);
        eprintln!(
            "RAW_ALLOCATION_FOUR_COPY_RECEIPT_ONLY compatibility_trees=1 not_producer_authority"
        );
        let workflow = body["child"]["workflow_id"].as_str().unwrap().to_owned();
        drop(body);
        let op = Operation::begin_at_root(&c, &p, &root, Instant::now()).unwrap();
        allocation_envelope::take_materializations();
        let result = member_commands(&c, &p, &workflow);
        let ids = op.finish(&c, result).unwrap();
        assert!(ids.contains(&command));
        assert_eq!(
            allocation_envelope::take_materializations(),
            0,
            "ID enumeration must not decode any allocation payload"
        );
        assert_eq!(c.total_changes(), writes);
        eprintln!(
            "FOUR_COPY_RAW_COMMAND_MEMBERSHIP ids={} compatibility_trees=0",
            ids.len()
        );

        let op = Operation::begin_at_root(&c, &p, &root, Instant::now()).unwrap();
        let remaining = read_operation::remaining_work(&c);
        read_operation::step(&c, remaining).unwrap();
        allocation_envelope::take_materializations();
        let result = member_commands(&c, &p, &workflow);
        assert_eq!(op.finish(&c, result).err(), Some(Error("RESOURCE_LIMIT")));
        assert_eq!(allocation_envelope::take_materializations(), 0);
        assert_eq!(c.total_changes(), writes);
        // A separate cold complete-prefix invocation establishes the actual
        // original resource/validation order, with no large caller-owned tree.
        let writes = c.total_changes();
        let op = Operation::begin_at_root(&c, &p, &root, Instant::now()).unwrap();
        expansion_publication::take_membership_gate_probe();
        allocation_envelope::take_materializations();
        let result = expansion_publication::load_workflow_context(&c, &p, &root, &workflow);
        let error = op.finish(&c, result).err();
        let probe = expansion_publication::take_membership_gate_probe();
        let materializations = allocation_envelope::take_materializations();
        eprintln!(
            "FOUR_COPY_COLD_PREFIX error={error:?} compatibility_trees={materializations} gates={probe:?}"
        );
        assert_eq!(error, Some(Error("RESOURCE_LIMIT")));
        assert_eq!(
            probe.copy_visits, 0,
            "raw retention must not walk a compatibility Value"
        );
        assert_eq!(
            probe.binding_walks, 0,
            "resource error precedes derived candidate/Definition walking"
        );
        assert_eq!(
            materializations, 0,
            "structural work refusal precedes compatibility decoding"
        );
        assert_eq!(c.total_changes(), writes);
    }
}

#[test]
#[ignore = "requires a fresh owned genuine fixture and unchanged 200k comparison profile"]
fn typed_child_guard_still_materializes_large_unknown_root() {
    check_remaining_fact_shape(RemainingFactShape::UnknownRoot);
}

#[test]
#[ignore = "requires a fresh owned genuine fixture and unchanged 200k comparison profile"]
fn typed_child_guard_still_materializes_large_nested_row() {
    check_remaining_fact_shape(RemainingFactShape::NestedRow);
}

#[test]
#[ignore = "requires a fresh owned genuine fixture and unchanged 200k comparison profile"]
fn escaped_membership_uses_real_legacy_storage_fallback() {
    let path = std::path::PathBuf::from(std::env::var("INDEPENDENT_NATIVE2_FIXTURE").unwrap());
    let p = flow_model::profile::parse(
        &std::fs::read(std::env::var("INDEPENDENT_NATIVE2_PROFILE").unwrap()).unwrap(),
        true,
    )
    .unwrap();
    let root = Root::open(&path, false).unwrap();
    let c = Connection::open(root.sqlite_path().unwrap()).unwrap();
    let (sequence, command, original): (i64, String, Vec<u8>) = c.query_row(
        "SELECT sequence,entity_id,canonical_body FROM facts WHERE kind=?1 ORDER BY sequence LIMIT 1", [KIND],
        |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?)),
    ).unwrap();
    let mut body = json::parse(&original, p.limits).unwrap();
    let key = slot_key(&body["child"], &p).unwrap();
    let workflow = body["child"]["workflow_id"].as_str().unwrap().to_owned();
    // Native metadata remains intact. This is a deliberately false candidate,
    // not a positive publication or an authority factory. Canonical NUL escapes
    // cost six encoded bytes each but only one decoded UTF-8 byte.
    body["child"]["row"]["fallback_negative"] = Value::String("\0".repeat(100_000));
    for (birth, projection, id) in [
        (sequence, PROJECTION, command.as_str()),
        (sequence + 1, SLOT, key.as_str()),
    ] {
        body["committed_sequence"] = Value::String(birth.to_string());
        let raw = canonical(&body, &p).unwrap();
        let digest = identity::blob_digest(&raw);
        c.execute(
            "UPDATE facts SET canonical_body=?1,body_digest=?2 WHERE sequence=?3",
            params![&raw, &digest, birth],
        )
        .unwrap();
        c.execute("UPDATE read_projection_versions SET body=?1,body_digest=?2 WHERE projection_name=?3 AND entity_key=?4 AND valid_from=?5", params![&raw,&digest,projection,id,birth]).unwrap();
    }
    drop(body);
    let writes = c.total_changes();
    let op = Operation::begin_at_root(&c, &p, &root, Instant::now()).unwrap();
    expansion_publication::take_membership_gate_probe();
    allocation_envelope::take_materializations();
    let result = expansion_publication::load_workflow_context(&c, &p, &root, &workflow);
    let error = op.finish(&c, result).err();
    let probe = expansion_publication::take_membership_gate_probe();
    let trees = allocation_envelope::take_materializations();
    eprintln!(
        "ESCAPED_LEGACY_FALLBACK error={error:?} compatibility_trees={trees} gates={probe:?}"
    );
    assert!(
        probe.legacy_retained > 0,
        "must reach actual legacy retention, not an artificial forced branch"
    );
    assert!(trees > 0);
    assert!(matches!(
        error,
        Some(Error("RESOURCE_LIMIT" | "CORRUPT_STORE"))
    ));
    assert_eq!(c.total_changes(), writes);
    // The same real fallback-sized payload with an unknown seal must fail its
    // earlier association gate, not selection/admission or compatibility parsing.
    let raw: Vec<u8> = c
        .query_row(
            "SELECT canonical_body FROM facts WHERE sequence=?1",
            [sequence],
            |row| row.get(0),
        )
        .unwrap();
    let mut body = json::parse(&raw, p.limits).unwrap();
    body["child"]["seal_id"] = Value::String(format!("expansion:sha256:{}", "f".repeat(64)));
    let unknown_key = slot_key(&body["child"], &p).unwrap();
    for (birth, projection, id) in [
        (sequence, PROJECTION, command.as_str()),
        (sequence + 1, SLOT, key.as_str()),
    ] {
        body["committed_sequence"] = Value::String(birth.to_string());
        let raw = canonical(&body, &p).unwrap();
        let digest = identity::blob_digest(&raw);
        c.execute(
            "UPDATE facts SET canonical_body=?1,body_digest=?2 WHERE sequence=?3",
            params![&raw, &digest, birth],
        )
        .unwrap();
        let changed = c.execute("UPDATE read_projection_versions SET body=?1,body_digest=?2,entity_key=?6 WHERE projection_name=?3 AND entity_key=?4 AND valid_from=?5", params![&raw,&digest,projection,id,birth,if projection == SLOT { unknown_key.as_str() } else { id }]).unwrap();
        assert_eq!(changed, 1);
    }
    drop(body);
    drop(raw);
    let writes = c.total_changes();
    let op = Operation::begin_at_root(&c, &p, &root, Instant::now()).unwrap();
    expansion_publication::take_membership_gate_probe();
    allocation_envelope::take_materializations();
    let result = expansion_publication::load_workflow_context(&c, &p, &root, &workflow);
    assert_eq!(op.finish(&c, result).err(), Some(Error("CORRUPT_STORE")));
    let probe = expansion_publication::take_membership_gate_probe();
    assert_eq!(probe.raw_retained, 0);
    assert_eq!(probe.legacy_retained, 0);
    assert_eq!(probe.copy_guard_checks, 0);
    assert_eq!(allocation_envelope::take_materializations(), 0);
    assert_eq!(c.total_changes(), writes);
    eprintln!("ESCAPED_UNKNOWN_SEAL_PRECEDENCE compatibility_trees=0 gates={probe:?}");
}

#[test]
#[ignore = "requires a fresh owned genuine fixture and unchanged 200k comparison profile"]
fn raw_slot_membership_defers_large_graphs_and_shape_gates() {
    let path = std::path::PathBuf::from(std::env::var("INDEPENDENT_NATIVE2_FIXTURE").unwrap());
    let p = flow_model::profile::parse(
        &std::fs::read(std::env::var("INDEPENDENT_NATIVE2_PROFILE").unwrap()).unwrap(),
        true,
    )
    .unwrap();
    assert_eq!(p.limits.nodes, 200_000);
    assert_eq!(p.limit("parser_memory_bytes").unwrap(), 67_108_864);
    let root = Root::open(&path, false).unwrap();
    let c = Connection::open(root.sqlite_path().unwrap()).unwrap();
    let (sequence, workflow, original): (i64, String, Vec<u8>) = c.query_row(
        "SELECT sequence,entity_id,canonical_body FROM facts WHERE kind=?1 ORDER BY sequence LIMIT 1", [SLOT_KIND],
        |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?)),
    ).unwrap();
    for (label, location, trees) in [
        ("unknown_root", vec!["aaa"], 0),
        ("nested_row", vec!["child", "row"], 0),
        ("command_type", vec!["child", "command_id"], 0),
    ] {
        let mut body = json::parse(&original, p.limits).unwrap();
        let mut target = &mut body;
        for key in &location {
            target = &mut target[*key];
        }
        *target = Value::Array(Vec::new());
        let fixed_nodes = shape(&body, 0).0;
        let objects = (p.limits.nodes - fixed_nodes) / 2;
        let raw = fact_bytes_with_small_objects(&body, &location, objects, &p);
        assert!(raw.len() <= p.limits.bytes);
        c.execute(
            "UPDATE facts SET canonical_body=?1,body_digest=?2 WHERE sequence=?3",
            params![&raw, identity::blob_digest(&raw), sequence],
        )
        .unwrap();
        drop(body);
        drop(raw);
        let writes = c.total_changes();
        let op = Operation::begin_at_root(&c, &p, &root, Instant::now()).unwrap();
        allocation_envelope::take_materializations();
        let mut visits = 0;
        let result = visit_member_receipts(&c, &p, &workflow, 1, None, &mut |_| {
            visits += 1;
            Ok(())
        });
        assert_eq!(
            op.finish(&c, result),
            Err(Error("CORRUPT_STORE")),
            "{label}"
        );
        assert_eq!(visits, 0);
        assert_eq!(
            allocation_envelope::take_materializations(),
            trees,
            "neither allocation nor adversarial slot is decoded before refusal: {label}"
        );
        assert_eq!(c.total_changes(), writes);
        eprintln!(
            "RAW_SLOT_REFUSAL location={label} objects={objects} fixed_nodes={fixed_nodes} allocation_compatibility_trees={trees} callbacks=0"
        );
    }
}

#[test]
#[ignore = "requires a fresh owned genuine fixture and unchanged 200k comparison profile"]
fn typed_child_fact_rejects_small_object_corruption() {
    let path = std::path::PathBuf::from(std::env::var("INDEPENDENT_NATIVE2_FIXTURE").unwrap());
    let p = flow_model::profile::parse(
        &std::fs::read(std::env::var("INDEPENDENT_NATIVE2_PROFILE").unwrap()).unwrap(),
        true,
    )
    .unwrap();
    assert_eq!(p.limits.nodes, 200_000);
    assert_eq!(p.limits.bytes, 1_048_576);
    assert_eq!(p.limit("parser_memory_bytes").unwrap(), 67_108_864);
    let root = Root::open(&path, false).unwrap();
    let c = Connection::open(root.sqlite_path().unwrap()).unwrap();
    let (sequence, command, original): (i64, String, Vec<u8>) = c.query_row(
        "SELECT sequence,entity_id,canonical_body FROM facts WHERE kind=?1 ORDER BY sequence LIMIT 1", [KIND],
        |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?)),
    ).unwrap();
    // Deliberate corruption of one genuine fact, not positive SQL history:
    // retain its native envelope but make child the wrong structural type.
    let mut envelope = json::parse(&original, p.limits).unwrap();
    envelope["child"] = Value::Array(Vec::new());
    let fixed_nodes = shape(&envelope, 0).0;
    let objects = (p.limits.nodes - fixed_nodes) / 2;
    let raw = fact_bytes_with_small_objects(&envelope, &["child"], objects, &p);
    assert!(raw.len() <= p.limits.bytes);
    let raw_bytes = raw.len();
    // Retain the original generic shape as a diagnostic oracle, outside native
    // invocation. Drop it before testing the typed native decoder.
    let parsed = json::parse(&raw, p.limits).unwrap();
    let items = parsed["child"].as_array().unwrap();
    assert_eq!(items.len(), objects);
    assert!(items.iter().all(|item| {
        item.as_object()
            .is_some_and(|map| map.len() == 1 && map.get("") == Some(&object!(0)))
    }));
    assert_eq!(shape(&parsed, 0).0, fixed_nodes + 2 * objects);
    eprintln!(
        "GENERIC_SMALL_OBJECT_REFERENCE objects={objects} fixed_nodes={fixed_nodes} raw_bytes={raw_bytes} array_capacity={} value_bytes={} parser_memory_bytes={}",
        items.capacity(),
        size_of::<Value>(),
        p.limit("parser_memory_bytes").unwrap()
    );
    drop(parsed);
    assert_eq!(
        json::parse_with_object_member(&raw, p.limits, "child"),
        Err(Error("INVALID_JSON"))
    );
    let digest = identity::blob_digest(&raw);
    c.execute(
        "UPDATE facts SET canonical_body=?1,body_digest=?2 WHERE sequence=?3",
        params![&raw, &digest, sequence],
    )
    .unwrap();
    drop(raw);
    drop(envelope);
    drop(original);
    let op = Operation::begin_at_root(&c, &p, &root, Instant::now()).unwrap();
    assert_eq!(
        op.finish(
            &c,
            file_outputs::read_fact(&c, &p, sequence, KIND, &command)
        )
        .err(),
        Some(Error("CORRUPT_STORE"))
    );

    // Digest failure must remain ahead of typed decoding, even on this input.
    c.execute(
        "UPDATE facts SET body_digest=?1 WHERE sequence=?2",
        params![format!("sha256:{}", "0".repeat(64)), sequence],
    )
    .unwrap();
    let op = Operation::begin_at_root(&c, &p, &root, Instant::now()).unwrap();
    file_outputs::take_fact_parse_count();
    assert_eq!(
        op.finish(
            &c,
            file_outputs::read_fact(&c, &p, sequence, KIND, &command)
        )
        .err(),
        Some(Error("CORRUPT_STORE"))
    );
    assert_eq!(file_outputs::take_fact_parse_count(), 0);
    c.execute(
        "UPDATE facts SET body_digest=?1 WHERE sequence=?2",
        params![digest, sequence],
    )
    .unwrap();

    let op = Operation::begin_at_root(&c, &p, &root, Instant::now()).unwrap();
    let available = read_operation::remaining_work(&c);
    read_operation::step(&c, available).unwrap();
    file_outputs::take_fact_parse_count();
    let result = file_outputs::read_fact(&c, &p, sequence, KIND, &command);
    assert_eq!(op.finish(&c, result).err(), Some(Error("RESOURCE_LIMIT")));
    assert_eq!(file_outputs::take_fact_parse_count(), 0);
    let writes = c.total_changes();
    // Ordinary cold and public consumers retain the corruption error. This
    // time the wrong child container is rejected during typed decoding.
    let op = Operation::begin_at_root(&c, &p, &root, Instant::now()).unwrap();
    file_outputs::take_fact_parse_count();
    let result = read_child_uncached(&c, &p, &command, None, None);
    let result = op.finish(&c, result);
    assert_eq!(result.err(), Some(Error("CORRUPT_STORE")));
    assert_eq!(file_outputs::take_fact_parse_count(), 1);
    assert_eq!(c.total_changes(), writes);
    let workflow: String = c
        .query_row("SELECT command_id FROM workflows", [], |row| row.get(0))
        .unwrap();
    let snapshot = Snapshot::open(&path, &p).unwrap();
    file_outputs::take_fact_parse_count();
    assert_eq!(
        snapshot.workflow_expansion_child(&workflow, &command).err(),
        Some(Error("CORRUPT_STORE"))
    );
    assert!(file_outputs::take_fact_parse_count() > 0);
    eprintln!("SMALL_OBJECT_NATIVE_REFUSAL CORRUPT_STORE cold_and_public_reader");
    drop(snapshot);

    // The adjacent-slot fact uses the same typed boundary. A small valid-JSON
    // wrong-type child isolates kind routing without another large reference.
    let (slot_sequence, workflow, raw): (i64, String, Vec<u8>) = c.query_row(
        "SELECT sequence,entity_id,canonical_body FROM facts WHERE kind=?1 ORDER BY sequence LIMIT 1", [SLOT_KIND],
        |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?)),
    ).unwrap();
    let mut slot = json::parse(&raw, p.limits).unwrap();
    slot["child"] = object!([null]);
    let raw = canonical(&slot, &p).unwrap();
    c.execute(
        "UPDATE facts SET canonical_body=?1,body_digest=?2 WHERE sequence=?3",
        params![raw, identity::blob_digest(&raw), slot_sequence],
    )
    .unwrap();
    let op = Operation::begin_at_root(&c, &p, &root, Instant::now()).unwrap();
    file_outputs::take_fact_parse_count();
    let result = file_outputs::read_fact(&c, &p, slot_sequence, SLOT_KIND, &workflow);
    assert_eq!(op.finish(&c, result).err(), Some(Error("CORRUPT_STORE")));
    assert_eq!(file_outputs::take_fact_parse_count(), 1);
}

#[test]
fn borrowed_allocation_slot_matches_owned_oracle_without_mutating_sources() {
    let p = profile();
    for segment in [None, Some(Value::Null), Some(object!({"segment":"λ"}))] {
        let mut body = object!({"child":toy_body(),"incarnation":"incarnation",
            "owner_generation":"1","committed_sequence":"12"});
        if let Some(segment) = segment {
            body["execution_segment"] = segment;
        }
        let before = body.clone();
        for sequence in [13, 100, i64::MAX] {
            let mut expected = body.clone();
            expected["committed_sequence"] = sequence.to_string().into();
            assert!(slot_matches_allocation(&body, sequence, &expected).unwrap());
            assert_eq!(
                allocation_slot_canonical(&body, sequence, &p)
                    .unwrap()
                    .as_bytes(),
                canonical(&expected, &p).unwrap()
            );
            let mut variants = vec![Value::Null, object!({}), body.clone()];
            for key in [
                "child",
                "incarnation",
                "owner_generation",
                "committed_sequence",
                "execution_segment",
            ] {
                let mut missing = expected.clone();
                missing.as_object_mut().unwrap().remove(key);
                variants.push(missing);
                let mut changed = expected.clone();
                changed[key] = object!({"late":"different"});
                variants.push(changed);
            }
            let mut extra = expected.clone();
            extra["unexpected"] = Value::Null;
            variants.push(extra);
            for actual in variants {
                assert_eq!(
                    slot_matches_allocation(&body, sequence, &actual).unwrap(),
                    actual == expected
                );
            }
            let bytes = canonical(&expected, &p).unwrap().len();
            for maximum in [bytes, bytes - 1] {
                let mut limited = p.clone();
                limited.limits.bytes = maximum;
                let borrowed = allocation_slot_canonical(&body, sequence, &limited)
                    .map(|v| v.as_bytes().to_vec());
                assert_eq!(borrowed, canonical(&expected, &limited));
            }
            for nodes in [1, 4, p.limits.nodes] {
                let mut limited = p.clone();
                limited.limits.nodes = nodes;
                assert_eq!(
                    allocation_slot_canonical(&body, sequence, &limited)
                        .map(|v| v.as_bytes().to_vec()),
                    canonical(&expected, &limited)
                );
            }
            for depth in [1, 2, 3, p.limits.depth] {
                let mut limited = p.clone();
                limited.limits.depth = depth;
                assert_eq!(
                    allocation_slot_canonical(&body, sequence, &limited)
                        .map(|v| v.as_bytes().to_vec()),
                    canonical(&expected, &limited)
                );
            }
            assert_eq!(body, before);
        }
    }
    for body in [
        Value::Null,
        object!({}),
        object!({"child":null,"incarnation":null,"owner_generation":null,"wrong":null}),
    ] {
        assert_eq!(
            slot_matches_allocation(&body, 1, &Value::Null),
            Err(Error("CORRUPT_STORE"))
        );
        assert_eq!(
            allocation_slot_canonical(&body, 1, &p).err(),
            Some(Error("CORRUPT_STORE"))
        );
    }
}

#[test]
fn pair_preserves_full_bytes_capacity_and_shared_clone_identity() {
    let value = toy();
    let encoding = value.allocation_encoding().unwrap();
    let bytes = identity::canonical(&toy_body(), profile().limits).unwrap();
    assert_eq!(value.encoded_bytes().unwrap(), bytes.len());
    assert_eq!(encoding.digest(), identity::blob_digest(&bytes));
    assert!(encoding.digest.capacity() > encoding.digest().len());
    assert_eq!(
        encoding.retained_bytes().unwrap(),
        size_of::<AllocationEncoding>() + encoding.digest.capacity() + 2 * size_of::<usize>()
    );
    let cloned = value.clone();
    assert!(std::ptr::eq::<Value>(&*value, &*cloned));
    assert!(std::ptr::eq(
        encoding,
        cloned.allocation_encoding().unwrap()
    ));
    assert_eq!(
        encoding.digest().as_ptr(),
        cloned.allocation_encoding().unwrap().digest().as_ptr()
    );
    let c = Connection::open_in_memory().unwrap();
    let mut owned = cloned.into_owned(&c).unwrap();
    owned["child"]["seal_id"] = "owned copy only".into();
    assert_eq!(*value, toy_body());
}

#[test]
fn all_four_numeric_limits_are_bound_not_just_profile_identity() {
    let value = toy();
    let limits = profile().limits;
    assert!(value.allocation_encoding().unwrap().matches_limits(limits));
    for field in ["bytes", "nodes", "depth", "integer_digits"] {
        let mut changed = limits;
        match field {
            "bytes" => changed.bytes -= 1,
            "nodes" => changed.nodes -= 1,
            "depth" => changed.depth -= 1,
            "integer_digits" => changed.integer_digits -= 1,
            _ => unreachable!(),
        }
        assert!(
            !value.allocation_encoding().unwrap().matches_limits(changed),
            "{field}"
        );
    }
}

#[test]
fn raw_and_shaped_factories_have_no_allocation_encoding() {
    let p = profile();
    let c = Connection::open_in_memory().unwrap();
    let raw = ReadValue::with_size_bound(toy_body(), toy().encoded_bytes().unwrap());
    let shaped = ReadValue::with_logical_shape(
        Value::Null,
        4,
        read_operation::LogicalShape { nodes: 1, depth: 0 },
    );
    for value in [raw, shaped] {
        assert!(matches!(
            value.allocation_encoding(),
            Err(Error("CORRUPT_STORE"))
        ));
    }
    let op = Operation::begin(&c, &p, Instant::now()).unwrap();
    let raw = read_operation::memo_shared(&c, "raw", || Ok(Some(toy_body())))
        .unwrap()
        .unwrap();
    assert!(matches!(
        raw.allocation_encoding(),
        Err(Error("CORRUPT_STORE"))
    ));
    let ordinary = prime(
        &c,
        "toy",
        ReadValue::with_size_bound(toy_body(), toy().encoded_bytes().unwrap()),
    );
    assert!(matches!(
        ordinary.allocation_encoding(),
        Err(Error("CORRUPT_STORE"))
    ));
    // A cached ordinary carrier must fail before inspecting even a missing expected value.
    let result = verify_allocation_reference(&c, &p, &object!({"command_id":"toy"}), None);
    assert_eq!(op.finish(&c, result), Err(Error("CORRUPT_STORE")));
    // Actual wrong-family factory refusal is checked on the genuine native
    // family in check(), not fabricated through a sibling's private fields.
}

#[test]
fn warm_cache_retains_whole_body_and_metadata_and_reconstructs_same_arcs() {
    let c = Connection::open_in_memory().unwrap();
    let p = profile();
    let op = Operation::begin(&c, &p, Instant::now()).unwrap();
    let first = prime(&c, "toy", toy());
    let cloned = first.clone();
    let warm = read_operation::memo_prepared(&c, &key("toy"), || panic!("warm loader"))
        .unwrap()
        .unwrap();
    assert!(std::ptr::eq::<Value>(&*first, &*warm));
    assert!(std::ptr::eq(
        first.allocation_encoding().unwrap(),
        warm.allocation_encoding().unwrap()
    ));
    assert!(std::ptr::eq(
        cloned.allocation_encoding().unwrap(),
        warm.allocation_encoding().unwrap()
    ));
    assert_eq!(
        read_operation::retained_cache(&c),
        (
            1,
            first
                .encoded_bytes()
                .unwrap()
                .checked_add(
                    first
                        .allocation_encoding()
                        .unwrap()
                        .retained_bytes()
                        .unwrap()
                )
                .unwrap()
        )
    );
    op.finish(&c, Ok(())).unwrap();
}

#[test]
fn zero_exact_and_short_cache_caps_do_not_discount_metadata_or_body() {
    let value = toy();
    let wire = value.encoded_bytes().unwrap();
    let total = wire
        .checked_add(
            value
                .allocation_encoding()
                .unwrap()
                .retained_bytes()
                .unwrap(),
        )
        .unwrap();
    for (rows, cap, cached) in [(0, total, false), (1, total, true), (1, total - 1, false)] {
        let c = Connection::open_in_memory().unwrap();
        let mut p = profile();
        p.query_rows = rows;
        p.limits.bytes = cap; // Test-only retention cap; no installed profile edited.
        assert!(wire < cap);
        let op = Operation::begin(&c, &p, Instant::now()).unwrap();
        let loads = Cell::new(0);
        let load = || {
            loads.set(loads.get() + 1);
            Ok(Some(toy()))
        };
        let a = read_operation::memo_prepared(&c, "toy", load)
            .unwrap()
            .unwrap();
        let b = read_operation::memo_prepared(&c, "toy", load)
            .unwrap()
            .unwrap();
        assert_eq!(loads.get(), if cached { 1 } else { 2 });
        assert_eq!(
            read_operation::retained_cache(&c),
            if cached { (1, total) } else { (0, 0) }
        );
        assert_eq!(
            std::ptr::eq(
                a.allocation_encoding().unwrap(),
                b.allocation_encoding().unwrap()
            ),
            cached
        );
        op.finish(&c, Ok(())).unwrap();
    }
}

#[test]
fn eviction_and_new_operation_reload_despite_held_old_carrier() {
    let c = Connection::open_in_memory().unwrap();
    let mut p = profile();
    p.query_rows = 1;
    let loads = Cell::new(0);
    let load = || {
        loads.set(loads.get() + 1);
        Ok(Some(toy()))
    };
    let op = Operation::begin(&c, &p, Instant::now()).unwrap();
    let old = read_operation::memo_prepared(&c, "toy", load)
        .unwrap()
        .unwrap();
    read_operation::memo_prepared(&c, "evict", || {
        Ok(Some(ReadValue::with_size_bound(Value::Null, 4)))
    })
    .unwrap();
    assert_eq!(read_operation::retained_cache(&c), (1, 4));
    let reloaded = read_operation::memo_prepared(&c, "toy", load)
        .unwrap()
        .unwrap();
    assert_eq!(loads.get(), 2);
    assert!(!std::ptr::eq(
        old.allocation_encoding().unwrap(),
        reloaded.allocation_encoding().unwrap()
    ));
    op.finish(&c, Ok(())).unwrap();
    let op = Operation::begin(&c, &p, Instant::now()).unwrap();
    assert_eq!(read_operation::retained_cache(&c), (0, 0));
    let fresh = read_operation::memo_prepared(&c, "toy", load)
        .unwrap()
        .unwrap();
    assert_eq!(loads.get(), 3);
    assert!(!std::ptr::eq(
        old.allocation_encoding().unwrap(),
        fresh.allocation_encoding().unwrap()
    ));
    assert_eq!(old, fresh);
    op.finish(&c, Ok(())).unwrap();
}

#[test]
fn checked_full_retention_overflow_inserts_nothing() {
    let c = Connection::open_in_memory().unwrap();
    let p = profile();
    let op = Operation::begin(&c, &p, Instant::now()).unwrap();
    let value = ReadValue::with_allocation_encoding(
        Value::Null,
        usize::MAX,
        std::sync::Arc::new(AllocationEncoding {
            digest: "toy-only".into(),
            limits: p.limits,
        }),
    );
    let result = match value {
        Err(e) => Err(e),
        Ok(value) => read_operation::memo_prepared(&c, "overflow", || Ok(Some(value))).map(|_| ()),
    };
    assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
    assert_eq!(read_operation::retained_cache(&c), (0, 0));
    op.finish(&c, Ok(())).unwrap();
}

fn forged_references(genuine: &Value) -> Vec<(&'static str, Option<Value>)> {
    let mut cases = vec![
        ("missing-root", None),
        ("null-root", Some(Value::Null)),
        ("array-root", Some(object!([]))),
        ("string-root", Some(object!("wrong"))),
        ("number-root", Some(object!(0))),
        ("bool-root", Some(object!(true))),
    ];
    for field in ["seal_id", "allocation_sequence", "allocation_digest"] {
        let mut changed = genuine.clone();
        changed[field] = format!("{}!", genuine[field].as_str().unwrap()).into();
        cases.push((field, Some(changed)));
        let mut missing = genuine.clone();
        missing.as_object_mut().unwrap().remove(field);
        cases.push(("missing-field", Some(missing.clone())));
        // Preserve cardinality to reach required-name lookup, not only len!=3.
        missing["substituted_name"] = Value::Null;
        cases.push(("substituted-field-name", Some(missing)));
        for wrong in [
            Value::Null,
            object!(0),
            object!(true),
            object!([]),
            object!({}),
        ] {
            let mut changed = genuine.clone();
            changed[field] = wrong;
            cases.push(("field-type", Some(changed)));
        }
    }
    let mut extra = genuine.clone();
    extra["extra"] = Value::Null;
    cases.push(("extra-field", Some(extra)));
    cases
}

#[test]
fn toy_borrowed_comparison_rejects_every_shape_and_field_mismatch() {
    let p = profile();
    let genuine = reference(&toy_body(), p.limits);
    for (name, expected) in forged_references(&genuine) {
        let c = Connection::open_in_memory().unwrap();
        let op = Operation::begin(&c, &p, Instant::now()).unwrap();
        prime(&c, "toy", toy());
        let command = object!({"command_id":"toy"});
        verify_allocation_reference(&c, &p, &command, Some(&genuine)).unwrap();
        let result = verify_allocation_reference(&c, &p, &command, expected.as_ref());
        assert_eq!(op.finish(&c, result), Err(Error("CORRUPT_STORE")), "{name}");
    }
}

#[test]
fn warm_borrow_work_counts_four_limits_names_nodes_and_both_utf8_sides() {
    let c = Connection::open_in_memory().unwrap();
    let p = profile();
    let expected = reference(&toy_body(), p.limits);
    let command = object!({"command_id":"toy"});
    let op = Operation::begin(&c, &p, Instant::now()).unwrap();
    prime(&c, "toy", toy());
    let before = read_operation::remaining_work(&c);
    verify_allocation_reference(&c, &p, &command, Some(&expected)).unwrap();
    assert_eq!(
        before - read_operation::remaining_work(&c),
        warm_work(&expected)
    );
    op.finish(&c, Ok(())).unwrap();
}

#[test]
fn exact_one_short_zero_and_latched_comparison_work_remain_finite() {
    let p = profile();
    let expected = reference(&toy_body(), p.limits);
    let cost = warm_work(&expected);
    for allowed in [0, cost - 1, cost] {
        let c = Connection::open_in_memory().unwrap();
        let op = Operation::begin(&c, &p, Instant::now()).unwrap();
        let held = prime(&c, "toy", toy());
        let left = read_operation::remaining_work(&c);
        read_operation::step(&c, left.checked_sub(allowed).unwrap()).unwrap();
        let result =
            verify_allocation_reference(&c, &p, &object!({"command_id":"toy"}), Some(&expected));
        if allowed == cost {
            assert_eq!(result, Ok(()));
        } else {
            assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
        }
        assert!(held.allocation_encoding().is_ok());
        assert_eq!(read_operation::step(&c, 1), Err(Error("RESOURCE_LIMIT")));
        assert_eq!(op.finish(&c, Ok(())), Err(Error("RESOURCE_LIMIT")));
    }
}

#[test]
fn held_warm_encoding_cannot_mask_latched_artifact_deadline() {
    // Representation-only toy memo: this is not cold native validation or a
    // real-clock expiration test. The coordinator-owned cfg hook latches state2.
    let c = Connection::open_in_memory().unwrap();
    let p = profile();
    let command = object!({"command_id":"toy"});
    let expected = reference(&toy_body(), p.limits);
    let op = Operation::begin(&c, &p, Instant::now()).unwrap();
    let held = prime(&c, "toy", toy());
    let warm = read_child(&c, &p, "toy").unwrap().unwrap();
    assert!(std::ptr::eq(
        held.allocation_encoding().unwrap(),
        warm.allocation_encoding().unwrap()
    ));
    read_operation::latch_artifact_deadline_for_test(&c);
    assert_eq!(
        verify_allocation_reference(&c, &p, &command, None),
        Err(Error("ARTIFACT_DEADLINE"))
    );
    assert_eq!(read_operation::step(&c, 0), Err(Error("ARTIFACT_DEADLINE")));
    assert_eq!(
        held.allocation_encoding().unwrap().digest(),
        expected["allocation_digest"].as_str().unwrap()
    );
    assert_eq!(op.finish(&c, Ok(())), Err(Error("ARTIFACT_DEADLINE")));

    // A NEW finite operation may load a new toy carrier. The old held metadata
    // neither renews the stopped operation nor installs a cross-operation proof.
    let op = Operation::begin(&c, &p, Instant::now()).unwrap();
    assert_eq!(read_operation::retained_cache(&c), (0, 0));
    let reloaded = prime(&c, "toy", toy());
    assert!(!std::ptr::eq(
        held.allocation_encoding().unwrap(),
        reloaded.allocation_encoding().unwrap()
    ));
    verify_allocation_reference(&c, &p, &command, Some(&expected)).unwrap();
    op.finish(&c, Ok(())).unwrap();
}

/// ONE genuine helper invoked in all three existing native asset fixtures.
/// Own fresh bounded operations, no Snapshot held across unrelated campaigns.
pub(in crate::workspace) fn check(store: &Store<'_>, initial: &WorkflowInitialView, path: &str) {
    let c = &store.connection;
    let p = store.profile;
    let before = task_proposals::controls::image(c);
    let header = std::fs::read(store.root.path("format.json")).unwrap();
    take_allocation_reference_encoding_probe();
    let op = Operation::begin(c, p, Instant::now()).unwrap();
    let family = expansion_families::read(c, p, initial, path);
    let family = op.finish(c, family).unwrap().unwrap();
    assert!(family.family_encoding().is_ok());
    assert!(matches!(
        family.allocation_encoding(),
        Err(Error("CORRUPT_STORE"))
    ));
    let members = family["outputs"]["result"]["collection"]
        .as_array()
        .unwrap();
    if members.is_empty() {
        eprintln!("allocation encoding: empty family; native child subcases SKIPPED (no child)");
    }
    for (ordinal, member) in members.iter().enumerate() {
        let id = member["command_id"].as_str().unwrap();
        take_allocation_encoding_mint_probe();
        let op = Operation::begin(c, p, Instant::now()).unwrap();
        let pair = (|| {
            let cold = read_child(c, p, id)?.ok_or(Error("CORRUPT_STORE"))?;
            assert_eq!(
                take_allocation_encoding_mint_probe(),
                (1, metadata_allocation_work()),
                "one selected cold child mints after all native gates"
            );
            let warm = read_child(c, p, id)?.ok_or(Error("CORRUPT_STORE"))?;
            assert_eq!(
                take_allocation_encoding_mint_probe(),
                (0, 0),
                "warm child shares metadata without another allocation"
            );
            Ok((cold, warm))
        })();
        let (cold, warm) = op.finish(c, pair).unwrap();
        let bytes = identity::canonical(&cold, p.limits).unwrap();
        let allocation_digest = identity::blob_digest(&bytes);
        let seq = cold["committed_sequence"]
            .as_str()
            .unwrap()
            .parse::<i64>()
            .unwrap();
        let mut slot = (*cold).clone();
        slot["committed_sequence"] = seq.checked_add(1).unwrap().to_string().into();
        let slot_bytes = identity::canonical(&slot, p.limits).unwrap();
        let slot_digest = identity::blob_digest(&slot_bytes);
        assert_ne!(
            allocation_digest, slot_digest,
            "positive shadowed SLOT digest control"
        );
        assert_eq!(cold.encoded_bytes().unwrap(), bytes.len());
        assert_eq!(
            cold.allocation_encoding().unwrap().digest(),
            allocation_digest
        );
        assert_ne!(cold.allocation_encoding().unwrap().digest(), slot_digest);
        assert!(cold.allocation_encoding().unwrap().matches_limits(p.limits));
        assert!(std::ptr::eq::<Value>(&*cold, &*warm));
        assert!(std::ptr::eq(
            cold.allocation_encoding().unwrap(),
            warm.allocation_encoding().unwrap()
        ));
        let cloned = cold.clone();
        assert!(std::ptr::eq(
            cold.allocation_encoding().unwrap(),
            cloned.allocation_encoding().unwrap()
        ));

        // Both genuine children exercise cold/warm metadata. The first alone
        // supplies the expensive mismatch/limits/corruption campaign; existing
        // full-family public controls retain both distinct/equal-Result members.
        if ordinal != 0 {
            continue;
        }

        // Obtain genuine admitted command in its own bounded operation.
        let op = Operation::begin(c, p, Instant::now()).unwrap();
        let admission = runtime_admissions::load(c, p, id);
        let admission = op.finish(c, admission).unwrap().unwrap();
        let command = &admission["command"];
        let expected = reference(&cold, p.limits); // Oracle outside active operation.
        assert_eq!(expected.as_object().unwrap().len(), 3);
        assert_eq!(admission["context"]["expansion_membership"], expected);
        for (name, supplied) in
            std::iter::once(("genuine", Some(expected.clone()))).chain(forged_references(&expected))
        {
            let op = Operation::begin(c, p, Instant::now()).unwrap();
            // A genuine positive establishes earlier cold gates in THIS operation.
            verify_allocation_reference(c, p, command, Some(&expected)).unwrap();
            take_allocation_reference_encoding_probe();
            let left = read_operation::remaining_work(c);
            let result = verify_allocation_reference(c, p, command, supplied.as_ref());
            if name == "genuine" {
                assert_eq!(
                    left - read_operation::remaining_work(c),
                    warm_work(&expected)
                );
                assert_eq!(op.finish(c, result), Ok(()));
            } else {
                assert_eq!(op.finish(c, result), Err(Error("CORRUPT_STORE")), "{name}");
            }
            assert_eq!(
                take_allocation_reference_encoding_probe(),
                0,
                "borrow does not enter old factory"
            );
        }
        check_writer_factory(c, p, command, &expected, bytes.len());
        check_foreign_limits(c, p, command, &cold, &expected);
        check_cold_faults(c, p, id, command, &expected, &cold);
    }
    take_allocation_reference_encoding_probe(); // Do not pollute public-query count scope.
    take_allocation_encoding_mint_probe();
    assert_eq!(task_proposals::controls::image(c), before);
    assert_eq!(
        std::fs::read(store.root.path("format.json")).unwrap(),
        header
    );
}

fn check_writer_factory(
    c: &Connection,
    p: &OperationalProfile,
    command: &Value,
    expected: &Value,
    body_bytes: usize,
) {
    let op = Operation::begin(c, p, Instant::now()).unwrap();
    read_child(c, p, command["command_id"].as_str().unwrap())
        .unwrap()
        .unwrap();
    take_allocation_reference_encoding_probe();
    let left = read_operation::remaining_work(c);
    let actual = allocation_reference(c, p, command);
    assert_eq!(left - read_operation::remaining_work(c), body_bytes + 1);
    assert_eq!(op.finish(c, actual).unwrap(), *expected);
    assert_eq!(
        take_allocation_reference_encoding_probe(),
        1,
        "real writer factory unchanged"
    );
}

fn shape(value: &Value, depth: usize) -> (usize, usize) {
    let children: Vec<&Value> = match value {
        Value::Object(fields) => fields.values().collect(),
        Value::Array(values) => values.iter().collect(),
        _ => Vec::new(),
    };
    children
        .into_iter()
        .fold((1, depth), |(nodes, deepest), child| {
            let (n, d) = shape(child, depth + 1);
            (nodes.checked_add(n).unwrap(), deepest.max(d))
        })
}

fn check_foreign_limits(
    c: &Connection,
    p: &OperationalProfile,
    command: &Value,
    body: &Value,
    expected: &Value,
) {
    let (nodes, depth) = shape(body, 0);
    let bytes = identity::canonical(body, p.limits).unwrap().len();
    for field in ["bytes", "nodes", "depth", "integer_digits"] {
        let current = match field {
            "bytes" => p.limits.bytes,
            "nodes" => p.limits.nodes,
            "depth" => p.limits.depth,
            "integer_digits" => p.limits.integer_digits,
            _ => unreachable!(),
        };
        let boundary = match field {
            "bytes" => bytes - 1,
            "nodes" => nodes - 1,
            "depth" => depth - 1,
            "integer_digits" => 1,
            _ => unreachable!(),
        };
        // At depth=64 a larger depth is invalid, so use another valid changed depth.
        let larger = if field == "depth" && current == 64 {
            63
        } else {
            current.checked_add(1).unwrap()
        };
        for limit in [larger, boundary, 0] {
            if limit == current {
                continue;
            }
            let mut foreign = p.clone(); // Construct BEFORE starting either operation.
            match field {
                "bytes" => foreign.limits.bytes = limit,
                "nodes" => foreign.limits.nodes = limit,
                "depth" => foreign.limits.depth = limit,
                "integer_digits" => foreign.limits.integer_digits = limit,
                _ => unreachable!(),
            }
            assert_eq!(foreign.profile_id, p.profile_id); // NOT a full-policy equivalence claim.
            let mut outcomes = Vec::new();
            let mut costs = Vec::new();
            for borrowed in [false, true] {
                let op = Operation::begin(c, p, Instant::now()).unwrap();
                read_child(c, p, command["command_id"].as_str().unwrap())
                    .unwrap()
                    .unwrap();
                take_allocation_reference_encoding_probe();
                let left = read_operation::remaining_work(c);
                let result = if borrowed {
                    verify_allocation_reference(c, &foreign, command, Some(expected))
                } else {
                    allocation_reference(c, &foreign, command).and_then(|actual| {
                        if actual == *expected {
                            Ok(())
                        } else {
                            Err(Error("CORRUPT_STORE"))
                        }
                    })
                };
                costs.push(left - read_operation::remaining_work(c));
                outcomes.push(op.finish(c, result));
                assert_eq!(
                    take_allocation_reference_encoding_probe(),
                    1,
                    "fallback {field}={limit}"
                );
            }
            assert_eq!(outcomes[0], outcomes[1], "old oracle {field}={limit}");
            assert_eq!(costs[1], costs[0] + 1 + 4, "warm lookup + all four checks");
            if limit == 0 {
                assert_eq!(outcomes[1], Err(Error("INVALID_LIMITS")));
            }
            if limit == boundary && field != "integer_digits" {
                assert_eq!(outcomes[1], Err(Error("RESOURCE_LIMIT")));
            }
            // Baseline canonical validates integer_digits, but does NOT impose
            // a digit-length cap on already parsed numbers. Never invent one.
        }
    }
}

fn check_cold_faults(
    c: &Connection,
    p: &OperationalProfile,
    id: &str,
    command: &Value,
    expected: &Value,
    held: &ReadValue,
) {
    let original = task_proposals::controls::image(c);
    for projection in [PROJECTION, SLOT] {
        c.execute_batch("SAVEPOINT allocation_encoding_fault")
            .unwrap();
        let entity = if projection == PROJECTION {
            id.to_owned()
        } else {
            slot_key(&held["child"], p).unwrap()
        };
        // Preserve digest length and all unrelated fields. SLOT fault occurs
        // after allocation fact/projection + mapped authority + complete SLOT fact.
        let changed = c.execute(
            "UPDATE read_projection_versions SET body_digest=CASE WHEN body_digest=?1 THEN ?2 ELSE ?1 END WHERE projection_name=?3 AND projection_version='1' AND entity_key=?4",
            params![format!("sha256:{}", "0".repeat(64)), format!("sha256:{}", "1".repeat(64)), projection, entity],
        ).unwrap();
        assert_eq!(changed, 1);
        let fault_image = task_proposals::controls::image(c);
        take_allocation_encoding_mint_probe();
        let op = Operation::begin(c, p, Instant::now()).unwrap();
        // No getter on an old carrier is accepted in place of this cold loader.
        // Supplying the genuine expected shape excludes an earlier shape refusal.
        let result = verify_allocation_reference(c, p, command, Some(expected));
        let result = op.finish(c, result);
        let minted = take_allocation_encoding_mint_probe();
        let after = task_proposals::controls::image(c);
        c.execute_batch("ROLLBACK TO allocation_encoding_fault; RELEASE allocation_encoding_fault")
            .unwrap();
        assert_eq!(result, Err(Error("CORRUPT_STORE")), "cold {projection}");
        assert_eq!(
            minted,
            (0, 0),
            "cold {projection} refuses before metadata mint"
        );
        assert_eq!(after, fault_image);
        assert_eq!(task_proposals::controls::image(c), original);
        assert!(held.allocation_encoding().is_ok());
        take_allocation_encoding_mint_probe();
        let op = Operation::begin(c, p, Instant::now()).unwrap();
        let restored = read_child(c, p, id);
        let restored = op.finish(c, restored).unwrap().unwrap();
        assert_eq!(
            take_allocation_encoding_mint_probe(),
            (1, metadata_allocation_work()),
            "restored cold loader independently mints and charges new metadata"
        );
        assert_eq!(restored, *held);
        assert!(!std::ptr::eq(
            held.allocation_encoding().unwrap(),
            restored.allocation_encoding().unwrap()
        ));
    }
}
