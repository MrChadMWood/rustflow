//! Admission equivalence only: self-consistent fact DATA is not native authority.
use super::*;
use std::{cell::Cell, time::Instant};

// Retained original semantic kernel, deliberately independent of the new shared
// metadata helper. Byte admission still exercises the original live SQL kernel.
fn original(
    c: &Connection,
    p: &OperationalProfile,
    sequence: i64,
    kind: &str,
    id: &str,
) -> Result<Value, Error> {
    let (raw, generation, incarnation) = read_fact_bytes(c, p, sequence, kind, id)?;
    let value = read_operation::native_phase(c, || {
        note_fact_parse();
        let parsed = match kind {
            "WORKFLOW_EXPANSION_CHILD_ALLOCATED" | "WORKFLOW_EXPANSION_CHILD_SLOT_ALLOCATED" => {
                json::parse_with_object_member(&raw, p.limits, "child")
            }
            _ => json::parse(&raw, p.limits),
        };
        parsed.map_err(|_| Error("CORRUPT_STORE"))
    })?;
    if read_operation::native_phase(c, || canonical(&value, p))? != raw {
        return Err(Error("CORRUPT_STORE"));
    }
    if value
        .get("owner_generation")
        .is_some_and(|value| value != &Value::String(generation.to_string()))
    {
        return Err(Error("CORRUPT_STORE"));
    }
    if value
        .get("incarnation")
        .is_some_and(|value| value != &Value::String(incarnation))
    {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(value)
}

// Same native registration fixture route as receipt_digest_admission_tests;
// positives originate in the writer, never an invented facts-only database.
fn fixture(test: impl FnOnce(&Connection, &OperationalProfile, i64, &str, &str, &[u8])) {
    let p = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    let root = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../target")
        .canonicalize()
        .unwrap()
        .join(format!("fact-read-{}", event_id("command").unwrap()));
    initialize(&root, &event_id("command").unwrap(), &p).unwrap();
    let mut store = Store::open(&root, &p).unwrap();
    let record = flow_model::asset::AssetPayload::parse(
        "asset_key",
        &object!({"namespace":"fact_read","path":["admission"]}),
        p.limits,
    )
    .unwrap()
    .record(p.limits)
    .unwrap();
    let receipt = store
        .register_asset_record(&store.stamp(), &event_id("command").unwrap(), &record)
        .unwrap();
    let sequence: i64 = receipt["committed_sequence"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    let (kind, id, raw): (String, String, Vec<u8>) = store
        .connection
        .query_row(
            "SELECT kind,entity_id,canonical_body FROM facts WHERE sequence=?1",
            [sequence],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    test(&store.connection, &p, sequence, &kind, &id, &raw);
}

fn replace(c: &Connection, sequence: i64, raw: &[u8]) {
    c.execute(
        "UPDATE facts SET canonical_body=?2,body_digest=?3 WHERE sequence=?1",
        params![sequence, raw, identity::blob_digest(raw)],
    )
    .unwrap();
}

fn parity(c: &Connection, p: &OperationalProfile, s: i64, kind: &str, id: &str) {
    take_fact_parse_count();
    let expected = original(c, p, s, kind, id);
    let count = take_fact_parse_count();
    assert_eq!(read_fact(c, p, s, kind, id), expected);
    assert_eq!(take_fact_parse_count(), count);
    let result = with_fact_read(c, p, s, kind, id, |view, raw| {
        assert!(view.as_value().is_none());
        assert_eq!(view.canonical_bytes(p.limits)?.as_ref(), raw);
        assert!(view.equals_value(expected.as_ref().unwrap())?);
        Ok(())
    });
    assert_eq!(result, expected.map(|_| ()));
    assert_eq!(take_fact_parse_count(), count);
}

#[test]
fn fact_read_original_parse_canonical_and_limit_errors() {
    fixture(|c, p, s, kind, id, raw| {
        parity(c, p, s, kind, id);
        let cases: &[&[u8]] = &[
            b"{",
            b"null true",
            b"{\"a\":0,\"a\":1}",
            b"{\"a\":0,\"b\":1,\"a\":2}",
            b"\"\\uD800\"",
            b"\"\xff\"",
            b"-0",
            b"1.0",
            b"9007199254740992",
            b"{\"b\":0,\"a\":1}",
            b" null",
            b"\"\\u0061\"",
            b"[[]]",
            b"[0,1]",
            b"null",
        ];
        for bytes in cases {
            replace(c, s, bytes);
            parity(c, p, s, kind, id);
        }
        for (bytes, field, value) in [
            (b"[[]]".as_slice(), "depth", 1),
            (b"[0,1]".as_slice(), "nodes", 2),
            (b"null".as_slice(), "bytes", 3),
            (b"null".as_slice(), "nodes", 0),
            (b"null".as_slice(), "depth", 0),
            (b"null".as_slice(), "depth", 65),
            (b"null".as_slice(), "integer_digits", 0),
            (b"null".as_slice(), "bytes", 0),
        ] {
            replace(c, s, bytes);
            let mut restricted = p.clone();
            match field {
                "depth" => restricted.limits.depth = value,
                "nodes" => restricted.limits.nodes = value,
                "bytes" => restricted.limits.bytes = value,
                "integer_digits" => restricted.limits.integer_digits = value,
                _ => unreachable!(),
            }
            parity(c, &restricted, s, kind, id);
        }
        replace(c, s, b"[0,1]");
        let mut exact = p.clone();
        exact.limits = flow_model::Limits {
            bytes: 5,
            depth: 2,
            nodes: 3,
            integer_digits: 1,
        };
        parity(c, &exact, s, kind, id);
        assert!(with_fact_read(c, &exact, s, kind, id, |_, _| Ok(())).is_ok());
        replace(c, s, raw);
    });
}

#[test]
fn fact_read_optional_metadata_and_nonobject_roots() {
    fixture(|c, p, s, kind, id, raw| {
        let original_value = json::parse(raw, p.limits).unwrap();
        let wide = Value::Array(vec![object!({"x":0}); 1000]);
        for value in [
            Value::Null,
            true.into(),
            0.into(),
            "x".into(),
            object!({}),
            wide.clone(),
        ] {
            replace(c, s, &canonical(&value, p).unwrap());
            parity(c, p, s, kind, id);
        }
        for name in ["owner_generation", "incarnation"] {
            for value in [
                Value::Null,
                false.into(),
                1.into(),
                "wrong".into(),
                wide.clone(),
                original_value[name].clone(),
            ] {
                let body = object!({name:value});
                replace(c, s, &canonical(&body, p).unwrap());
                parity(c, p, s, kind, id);
            }
        }
        replace(c, s, b"null");
        assert_eq!(
            with_fact_read(c, p, s, kind, id, |view, _| {
                assert!(view.is_null());
                Err::<(), _>(Error("CONSUMER_SENTINEL"))
            }),
            Err(Error("CONSUMER_SENTINEL"))
        );
    });
}

#[test]
fn fact_read_allocated_child_kind_preserves_conditional_parser() {
    fixture(|c, p, s, _, id, _| {
        for kind in [
            "WORKFLOW_EXPANSION_CHILD_ALLOCATED",
            "WORKFLOW_EXPANSION_CHILD_SLOT_ALLOCATED",
        ] {
            c.execute(
                "UPDATE facts SET kind=?2 WHERE sequence=?1",
                params![s, kind],
            )
            .unwrap();
            for bytes in [
                b"{}".as_slice(),
                b"{\"child\":null}",
                b"{\"child\":{}}",
                b"null",
                b"{\"child\":[]}",
            ] {
                replace(c, s, bytes);
                parity(c, p, s, kind, id);
            }
        }
    });
}

#[test]
fn fact_read_phase_expiry_latch_and_parse_count() {
    fixture(|c, p, s, kind, id, raw| {
        for bytes in [raw, b"{", b" null"] {
            replace(c, s, bytes);
            for phase in [1, 2, 3] {
                // A parse failure has no third phase to expire.
                if bytes == b"{" && phase == 3 {
                    continue;
                }
                for route in [0, 1, 2] {
                    take_fact_parse_count();
                    let operation = read_operation::Operation::begin(c, p, Instant::now()).unwrap();
                    read_operation::expire_after_native_phase(c, phase);
                    let consumed = Cell::new(false);
                    let result = match route {
                        0 => original(c, p, s, kind, id).map(|_| ()),
                        1 => read_fact(c, p, s, kind, id).map(|_| ()),
                        _ => with_fact_read(c, p, s, kind, id, |_, _| {
                            consumed.set(true);
                            Ok(())
                        }),
                    };
                    assert_eq!(operation.finish(c, result), Err(Error("ARTIFACT_DEADLINE")));
                    assert_eq!(take_fact_parse_count(), usize::from(phase >= 2));
                    assert!(!consumed.get());
                }
            }
        }
        replace(c, s, raw);
        let operation = read_operation::Operation::begin(c, p, Instant::now()).unwrap();
        read_operation::expire_after_native_phase(c, 4);
        take_fact_parse_count();
        let result = with_fact_read(c, p, s, kind, id, |_, _| {
            Err::<(), _>(Error("CONSUMER_SENTINEL"))
        });
        assert_eq!(operation.finish(c, result), Err(Error("CONSUMER_SENTINEL")));
        assert_eq!(take_fact_parse_count(), 1);
        let operation = read_operation::Operation::begin(c, p, Instant::now()).unwrap();
        let remaining = read_operation::remaining_work(c);
        assert_eq!(
            read_operation::step(c, remaining + 1),
            Err(Error("RESOURCE_LIMIT"))
        );
        take_fact_parse_count();
        assert_eq!(
            with_fact_read(c, p, s, kind, id, |_, _| panic!("latched")),
            Err::<(), _>(Error("RESOURCE_LIMIT"))
        );
        assert_eq!(take_fact_parse_count(), 0);
        assert_eq!(operation.finish(c, Ok(())), Err(Error("RESOURCE_LIMIT")));
    });
}

#[test]
fn fact_read_byte_admission_errors_precede_parsing() {
    fixture(|c, p, s, kind, id, raw| {
        for digest in ["short".to_owned(), identity::blob_digest(b"different")] {
            c.execute(
                "UPDATE facts SET body_digest=?2 WHERE sequence=?1",
                params![s, digest],
            )
            .unwrap();
            parity(c, p, s, kind, id);
            assert_eq!(
                with_fact_read(c, p, s, kind, id, |_, _| panic!("bad digest")),
                Err::<(), _>(Error("CORRUPT_STORE"))
            );
            assert_eq!(take_fact_parse_count(), 0);
        }
        replace(c, s, raw);
        parity(c, p, s, "WRONG_KIND", id);
        parity(c, p, s, kind, "wrong-id");
        c.execute("UPDATE facts SET owner_generation=(SELECT generation+1 FROM workspace_header WHERE singleton=1) WHERE sequence=?1", [s]).unwrap();
        parity(c, p, s, kind, id);
        assert_eq!(take_fact_parse_count(), 0);
    });
}
