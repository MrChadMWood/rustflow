//! Receipt digest export is separate from namespace and body admission.
use super::*;
use std::{cell::Cell, path::PathBuf, time::Instant};

#[path = "receipt_metadata_tests.rs"]
mod metadata_tests;

#[path = "receipt_owner_tests.rs"]
mod owner_tests;

#[path = "receipt_phase_tests.rs"]
mod phase_tests;

pub(super) fn mark_receipt_phase(index: usize) {
    phase_tests::mark(index);
}

pub(super) fn observe_owner(owned_text_bytes: usize) {
    owner_tests::observe(owned_text_bytes);
}

pub(super) fn observe_metadata(meta: &ReceiptMeta) {
    metadata_tests::observe(meta);
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Exports {
    bodies: usize,
    body_bytes: usize,
    digests: usize,
    digest_bytes: usize,
}

thread_local! {
    static EXPORTS: Cell<Option<Exports>> = const { Cell::new(None) };
}

struct Observation;
impl Observation {
    fn arm() -> Self {
        EXPORTS.with(|value| {
            assert!(value.get().is_none());
            value.set(Some(Exports::default()));
        });
        Self
    }
    fn reset(&self) {
        EXPORTS.with(|value| value.set(Some(Exports::default())));
    }
    fn get(&self) -> Exports {
        EXPORTS.with(|value| value.get().unwrap())
    }
}
impl Drop for Observation {
    fn drop(&mut self) {
        EXPORTS.with(Cell::take);
    }
}

pub(super) fn mark_body(bytes: usize) {
    EXPORTS.with(|value| {
        if let Some(mut count) = value.get() {
            count.bodies += 1;
            count.body_bytes += bytes;
            value.set(Some(count));
        }
    });
}
pub(super) fn mark_digest(bytes: usize) {
    EXPORTS.with(|value| {
        if let Some(mut count) = value.get() {
            count.digests += 1;
            count.digest_bytes += bytes;
            value.set(Some(count));
        }
    });
}

fn fixture() -> (OperationalProfile, PathBuf) {
    let p = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../target")
        .canonicalize()
        .unwrap()
        .join(format!(
            "receipt-digest-admission-{}",
            event_id("command").unwrap()
        ));
    initialize(&root, &event_id("command").unwrap(), &p).unwrap();
    (p, root)
}

struct Registered {
    intent: String,
    record: Value,
    receipt: Value,
    sequence: i64,
    request: String,
    body: Vec<u8>,
    digest: String,
}

fn register(store: &mut Store<'_>) -> Registered {
    let p = store.profile;
    let record = flow_model::asset::AssetPayload::parse(
        "asset_key",
        &object!({"namespace":"receipt","path":["digest"]}),
        p.limits,
    )
    .unwrap()
    .record(p.limits)
    .unwrap();
    let intent = event_id("command").unwrap();
    let receipt = store
        .register_asset_record(&store.stamp(), &intent, &record)
        .unwrap();
    let sequence = receipt["committed_sequence"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    let request = context_request_digest(
        "register_asset_record",
        record["record_id"].as_str().unwrap(),
        p,
    )
    .unwrap();
    let (body, digest) = store
        .connection
        .query_row(
            "SELECT receipt_body,receipt_digest FROM intents WHERE intent_id=?1",
            [&intent],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    Registered {
        intent,
        record,
        receipt,
        sequence,
        request,
        body,
        digest,
    }
}

fn receipt(
    c: &Connection,
    p: &OperationalProfile,
    registered: &Registered,
    prepared: bool,
) -> Result<Value, Error> {
    if prepared {
        lookup_registration_receipt(
            c,
            &registered.intent,
            Ok(registered.request.clone()),
            "register_asset_record",
            registered.sequence,
            p,
        )
    } else {
        lookup(c, &registered.intent, &registered.request, p)?.ok_or(Error("CORRUPT_STORE"))
    }
}

#[test]
fn receipt_digest_bad_byte_lengths_refuse_before_owned_export_both_paths() {
    let (p, root) = fixture();
    let mut store = Store::open(&root, &p).unwrap();
    let registered = register(&mut store);
    let c = &store.connection;
    let observation = Observation::arm();
    for prepared in [false, true] {
        for digest in [
            "x".repeat(65537),
            String::new(),
            "x".repeat(70),
            "x".repeat(72),
            "é".repeat(71),
        ] {
            c.execute(
                "UPDATE intents SET receipt_digest=?2 WHERE intent_id=?1",
                params![registered.intent, digest],
            )
            .unwrap();
            observation.reset();
            let writes = c.total_changes();
            let header = state(c).unwrap();
            let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
            let result = receipt(c, &p, &registered, prepared);
            assert_eq!(operation.finish(c, result), Err(Error("CORRUPT_STORE")));
            eprintln!(
                "receipt_digest_admission prepared={prepared} digest_bytes={} exports={:?}",
                digest.len(),
                observation.get()
            );
            assert_eq!(observation.get(), Exports::default());
            assert_eq!(c.total_changes(), writes);
            assert_eq!(state(c).unwrap(), header);
        }
        c.execute(
            "UPDATE intents SET receipt_digest=?2 WHERE intent_id=?1",
            params![registered.intent, registered.digest],
        )
        .unwrap();
        observation.reset();
        let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
        let result = receipt(c, &p, &registered, prepared);
        assert_eq!(operation.finish(c, result).unwrap(), registered.receipt);
        assert_eq!(
            observation.get(),
            Exports {
                bodies: 1,
                body_bytes: registered.body.len(),
                digests: 1,
                digest_bytes: 71
            }
        );
    }
    observation.reset();
    let writes = c.total_changes();
    assert_eq!(
        store
            .register_asset_record(&store.stamp(), &registered.intent, &registered.record)
            .unwrap(),
        registered.receipt
    );
    assert_eq!(store.connection.total_changes(), writes);
}

#[test]
fn receipt_digest_preflight_preserves_namespace_request_and_body_priority() {
    for prepared in [false, true] {
        for scenario in [
            "request",
            "body",
            "body_request",
            "construction",
            "launch",
            "capture_orphan",
        ] {
            let (p, root) = fixture();
            let mut store = Store::open(&root, &p).unwrap();
            let mut registered = register(&mut store);
            let owner = store.stamp();
            let c = &store.connection;
            let digest = "x".repeat(65537);
            c.execute(
                "UPDATE intents SET receipt_digest=?2 WHERE intent_id=?1",
                params![registered.intent, digest],
            )
            .unwrap();
            let mut bounded = flow_model::profile::parse(
                include_bytes!("../../../profiles/candidates/builder-linux.json"),
                true,
            )
            .unwrap();
            if scenario.contains("body") {
                bounded.limits.bytes = registered.body.len() - 1;
            }
            if scenario.ends_with("request") || scenario == "capture_orphan" {
                registered.request = identity::blob_digest(b"different request");
            }
            let expected = match scenario {
                "request" | "body_request" => Error("INTENT_COLLISION"),
                "body" => Error("RESOURCE_LIMIT"),
                "construction" => {
                    c.execute(
                        "INSERT INTO constructions VALUES(?1,?2,'COMMITTED',?3,?4,?5)",
                        params![
                            registered.intent,
                            identity::blob_digest(b"collision"),
                            b"{}".as_slice(),
                            identity::blob_digest(b"{}"),
                            registered.sequence
                        ],
                    )
                    .unwrap();
                    Error("INTENT_COLLISION")
                }
                "launch" => {
                    c.execute(
                        "INSERT INTO launches VALUES(?1,?2,?3,?4,?5,'QUIESCENT',?6,?7,?8)",
                        params![
                            event_id("command").unwrap(),
                            registered.intent,
                            registered.request,
                            owner.incarnation,
                            owner.generation,
                            b"{}".as_slice(),
                            identity::blob_digest(b"{}"),
                            registered.sequence
                        ],
                    )
                    .unwrap();
                    Error("INTENT_COLLISION")
                }
                "capture_orphan" => {
                    c.execute("INSERT INTO facts SELECT (SELECT max(sequence)+1 FROM facts),incarnation,owner_generation,?2,'SOURCE_CAPTURE_INTENDED',canonical_body,body_digest,causal_sequence,wall_utc FROM facts WHERE sequence=?1", params![registered.sequence, registered.intent]).unwrap();
                    Error("CORRUPT_STORE")
                }
                _ => unreachable!(),
            };
            let writes = c.total_changes();
            let header = state(c).unwrap();
            let observation = Observation::arm();
            let operation = read_operation::Operation::begin(c, &bounded, Instant::now()).unwrap();
            let result = receipt(c, &bounded, &registered, prepared);
            assert_eq!(
                operation.finish(c, result),
                Err(expected),
                "prepared={prepared} scenario={scenario}"
            );
            assert_eq!(observation.get(), Exports::default(), "{scenario}");
            assert_eq!(c.total_changes(), writes);
            assert_eq!(state(c).unwrap(), header);
        }
    }
}

#[test]
fn receipt_digest_exact_length_body_bounds_and_native_context_path_remain_independent() {
    let (p, root) = fixture();
    let mut store = Store::open(&root, &p).unwrap();
    let registered = register(&mut store);
    let c = &store.connection;
    let owner = store.stamp();
    let observation = Observation::arm();
    for prepared in [false, true] {
        for correct_digest in [false, true] {
            let digest = if correct_digest {
                registered.digest.clone()
            } else {
                "x".repeat(71)
            };
            c.execute(
                "UPDATE intents SET receipt_digest=?2 WHERE intent_id=?1",
                params![registered.intent, digest],
            )
            .unwrap();
            for exact_body in [false, true] {
                let mut bounded = flow_model::profile::parse(
                    include_bytes!("../../../profiles/candidates/builder-linux.json"),
                    true,
                )
                .unwrap();
                bounded.limits.bytes = registered.body.len() - usize::from(!exact_body);
                observation.reset();
                let writes = c.total_changes();
                let operation =
                    read_operation::Operation::begin(c, &bounded, Instant::now()).unwrap();
                let result = receipt(c, &bounded, &registered, prepared);
                let expected = if !exact_body {
                    Err(Error("RESOURCE_LIMIT"))
                } else if !correct_digest {
                    Err(Error("CORRUPT_STORE"))
                } else {
                    Ok(registered.receipt.clone())
                };
                assert_eq!(operation.finish(c, result), expected);
                assert_eq!(
                    observation.get(),
                    if exact_body {
                        Exports {
                            bodies: 1,
                            body_bytes: registered.body.len(),
                            digests: 1,
                            digest_bytes: 71,
                        }
                    } else {
                        Exports::default()
                    }
                );
                assert_eq!(c.total_changes(), writes);
            }
        }
    }
    c.execute(
        "UPDATE intents SET receipt_digest=?2 WHERE intent_id=?1",
        params![registered.intent, "x".repeat(65537)],
    )
    .unwrap();
    observation.reset();
    let writes = c.total_changes();
    let header = state(c).unwrap();
    let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
    let result = context_records::read(
        c,
        &p,
        &owner,
        registered.sequence,
        registered.record["record_id"].as_str().unwrap(),
        context_records::Kind::Asset("asset_key"),
    );
    assert_eq!(operation.finish(c, result), Err(Error("CORRUPT_STORE")));
    assert_eq!(observation.get(), Exports::default());
    assert_eq!(c.total_changes(), writes);
    assert_eq!(state(c).unwrap(), header);
    c.execute(
        "UPDATE intents SET receipt_digest=?2 WHERE intent_id=?1",
        params![registered.intent, registered.digest],
    )
    .unwrap();
    observation.reset();
    let repaired_writes = c.total_changes();
    let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
    let loaded = context_records::read(
        c,
        &p,
        &owner,
        registered.sequence,
        registered.record["record_id"].as_str().unwrap(),
        context_records::Kind::Asset("asset_key"),
    )
    .unwrap();
    assert_eq!(&*loaded, &registered.record);
    operation.finish(c, Ok(())).unwrap();
    assert_eq!(
        observation.get(),
        Exports {
            bodies: 1,
            body_bytes: registered.body.len(),
            digests: 1,
            digest_bytes: 71
        }
    );
    assert_eq!(c.total_changes(), repaired_writes);
}

#[test]
fn prepared_receipt_missing_binding_still_precedes_request_admission_error() {
    let (p, root) = fixture();
    let mut store = Store::open(&root, &p).unwrap();
    let registered = register(&mut store);
    let c = &store.connection;
    c.execute(
        "UPDATE intents SET receipt_digest=?2 WHERE intent_id=?1",
        params![registered.intent, "x".repeat(65537)],
    )
    .unwrap();
    let observation = Observation::arm();
    for (operation_name, sequence) in [
        ("wrong_operation", registered.sequence),
        ("register_asset_record", registered.sequence + 1),
    ] {
        let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
        let result = lookup_registration_receipt(
            c,
            &registered.intent,
            Err(Error("RESOURCE_LIMIT")),
            operation_name,
            sequence,
            &p,
        );
        assert_eq!(operation.finish(c, result), Err(Error("CORRUPT_STORE")));
        assert_eq!(observation.get(), Exports::default());
    }
    let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
    let result = lookup_registration_receipt(
        c,
        &registered.intent,
        Err(Error("RESOURCE_LIMIT")),
        "register_asset_record",
        registered.sequence,
        &p,
    );
    assert_eq!(operation.finish(c, result), Err(Error("RESOURCE_LIMIT")));
    assert_eq!(observation.get(), Exports::default());
    let missing = event_id("command").unwrap();
    let writes = c.total_changes();
    let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
    assert_eq!(
        operation.finish(c, lookup(c, &missing, &registered.request, &p)),
        Ok(None)
    );
    let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
    let result = lookup_registration_receipt(
        c,
        &missing,
        Err(Error("RESOURCE_LIMIT")),
        "register_asset_record",
        registered.sequence,
        &p,
    );
    assert_eq!(operation.finish(c, result), Err(Error("CORRUPT_STORE")));
    assert_eq!(observation.get(), Exports::default());
    assert_eq!(c.total_changes(), writes);
}

#[test]
fn receipt_digest_text_byte_gate_and_utf8_decode_have_explicit_refusal_order() {
    let (p, root) = fixture();
    let mut store = Store::open(&root, &p).unwrap();
    let registered = register(&mut store);
    let c = &store.connection;
    let observation = Observation::arm();
    for prepared in [false, true] {
        for length in [71, 72] {
            let mut bytes = vec![b'x'; length];
            bytes[length - 1] = 0xff;
            c.execute(
                "UPDATE intents SET receipt_digest=CAST(?2 AS TEXT) WHERE intent_id=?1",
                params![registered.intent, bytes],
            )
            .unwrap();
            observation.reset();
            let writes = c.total_changes();
            let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
            let result = receipt(c, &p, &registered, prepared);
            // Unsupported invalid UTF-8 at the admitted byte length retains
            // String decoding's STORAGE_IO. Invalid-length TEXT now refuses
            // CORRUPT_STORE before decoding, including malformed UTF-8 TEXT.
            let expected = if length == 71 {
                Error("STORAGE_IO")
            } else {
                Error("CORRUPT_STORE")
            };
            assert_eq!(operation.finish(c, result), Err(expected));
            assert_eq!(observation.get(), Exports::default());
            assert_eq!(c.total_changes(), writes);
        }
    }
}

#[test]
fn receipt_digest_strict_text_and_non_null_constraints_remain_authoritative() {
    let (p, root) = fixture();
    let mut store = Store::open(&root, &p).unwrap();
    let registered = register(&mut store);
    let c = &store.connection;
    let schema: String = c
        .query_row(
            "SELECT sql FROM sqlite_schema WHERE type='table' AND name='intents'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert!(schema.contains("STRICT") && schema.contains("receipt_digest TEXT NOT NULL"));
    let observation = Observation::arm();
    for digest in [
        rusqlite::types::Value::Blob(vec![b'x'; 65537]),
        rusqlite::types::Value::Null,
    ] {
        let writes = c.total_changes();
        let error = c
            .execute(
                "UPDATE intents SET receipt_digest=?2 WHERE intent_id=?1",
                params![registered.intent, digest],
            )
            .unwrap_err();
        assert_eq!(
            error.sqlite_error_code(),
            Some(rusqlite::ErrorCode::ConstraintViolation)
        );
        assert_eq!(c.total_changes(), writes);
        assert_eq!(observation.get(), Exports::default());
        for prepared in [false, true] {
            let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
            assert_eq!(
                operation
                    .finish(c, receipt(c, &p, &registered, prepared))
                    .unwrap(),
                registered.receipt
            );
            assert_eq!(
                observation.get(),
                Exports {
                    bodies: 1,
                    body_bytes: registered.body.len(),
                    digests: 1,
                    digest_bytes: 71
                }
            );
            assert_eq!(c.total_changes(), writes);
            observation.reset();
        }
    }
}
