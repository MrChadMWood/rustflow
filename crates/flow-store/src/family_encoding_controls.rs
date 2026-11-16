//! Independent UNRUN controls: child of expansion_families, not a public constructor.
//! Toy tokens below test representation/cache arithmetic ONLY, never native authority.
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
    object!({"toy_only":"escaped\n\t\"\\ λ","items":[null,true,7]})
}

// This private child can spell the parent's private field. This is deliberately
// NOT an authenticated family fixture and cannot establish DATA authority.
fn toy() -> ReadValue {
    let body = toy_body();
    let bytes = identity::canonical(&body, profile().limits).unwrap();
    let mut digest = String::with_capacity(128);
    digest.push_str(&identity::blob_digest(&bytes));
    ReadValue::with_family_encoding(body, bytes.len(), FamilyEncoding { digest }).unwrap()
}

#[test]
fn owned_pair_keeps_exact_bytes_and_shares_digest_without_string_clone() {
    let body = toy_body();
    let bytes = identity::canonical(&body, profile().limits).unwrap();
    let value = toy();
    assert_eq!(*value, body);
    assert_eq!(value.encoded_bytes().unwrap(), bytes.len());
    let encoding = value.family_encoding().unwrap();
    assert_eq!(encoding.digest(), identity::blob_digest(&bytes));
    assert_eq!(
        encoding.retained_bytes().unwrap(),
        size_of::<FamilyEncoding>() + encoding.digest.capacity() + 2 * size_of::<usize>()
    );
    assert!(encoding.digest.capacity() > encoding.digest().len());
    let cloned = value.clone();
    assert!(std::ptr::eq(encoding, cloned.family_encoding().unwrap()));
    assert_eq!(
        encoding.digest().as_ptr(),
        cloned.family_encoding().unwrap().digest().as_ptr()
    );
    assert!(std::ptr::eq::<Value>(&*value, &*cloned));
    // Only an explicitly owned result can be mutated, not the public Deref.
    let c = Connection::open_in_memory().unwrap();
    let mut owned = cloned.into_owned(&c).unwrap();
    owned["toy_only"] = "caller changed this copy".into();
    assert_eq!(*value, body);
    assert_eq!(encoding.digest(), identity::blob_digest(&bytes));
}

#[test]
fn ordinary_wire_and_warm_memo_cannot_promote_json_to_encoding() {
    let c = Connection::open_in_memory().unwrap();
    let p = profile();
    let body = toy_body();
    let bytes = identity::canonical(&body, p.limits).unwrap().len();
    let ordinary = ReadValue::with_size_bound(body.clone(), bytes);
    assert!(matches!(
        ordinary.family_encoding(),
        Err(Error("CORRUPT_STORE"))
    ));
    let shaped = ReadValue::with_logical_shape(
        Value::Null,
        4,
        read_operation::LogicalShape { nodes: 1, depth: 0 },
    );
    assert!(matches!(
        shaped.family_encoding(),
        Err(Error("CORRUPT_STORE"))
    ));
    let operation = Operation::begin(&c, &p, Instant::now()).unwrap();
    read_operation::memo_prepared(&c, "test-family", || Ok(Some(ordinary))).unwrap();
    let warm = read_operation::memo_prepared(&c, "test-family", || {
        panic!("ordinary cache hit must not invoke a replacement typed loader")
    })
    .unwrap()
    .unwrap();
    assert!(matches!(
        warm.family_encoding(),
        Err(Error("CORRUPT_STORE"))
    ));
    operation.finish(&c, Ok(())).unwrap();
}

#[test]
fn cached_proof_reconstructs_same_metadata_and_counts_full_body_plus_capacity() {
    let c = Connection::open_in_memory().unwrap();
    let p = profile();
    let body = toy_body();
    let bytes = identity::canonical(&body, p.limits).unwrap().len();
    let operation = Operation::begin(&c, &p, Instant::now()).unwrap();
    read_operation::memo_prepared(&c, "test-family", || {
        Ok(Some(ReadValue::with_size_bound(body, bytes)))
    })
    .unwrap();
    let ordinary = read_operation::retained_cache(&c);
    assert_eq!(ordinary, (1, bytes));
    operation.finish(&c, Ok(())).unwrap();

    let operation = Operation::begin(&c, &p, Instant::now()).unwrap();
    let first = read_operation::memo_prepared(&c, "test-family", || Ok(Some(toy())))
        .unwrap()
        .unwrap();
    let warm = read_operation::memo_prepared(&c, "test-family", || panic!("warm loader"))
        .unwrap()
        .unwrap();
    assert!(std::ptr::eq(
        first.family_encoding().unwrap(),
        warm.family_encoding().unwrap()
    ));
    assert!(std::ptr::eq::<Value>(&*first, &*warm));
    let typed = read_operation::retained_cache(&c);
    let metadata = first.family_encoding().unwrap().retained_bytes().unwrap();
    assert_eq!(typed, (1, bytes.checked_add(metadata).unwrap()));
    assert_eq!(typed.1.checked_sub(ordinary.1).unwrap(), metadata);
    operation.finish(&c, Ok(())).unwrap();
}

#[test]
fn evicted_held_carrier_survives_but_new_operation_must_load_again() {
    let c = Connection::open_in_memory().unwrap();
    let mut p = profile();
    p.query_rows = 1; // Private in-memory unit profile, not a deployed profile.
    let loads = Cell::new(0);
    let load = || {
        loads.set(loads.get() + 1);
        Ok(Some(toy()))
    };
    let operation = Operation::begin(&c, &p, Instant::now()).unwrap();
    let held = read_operation::memo_prepared(&c, "test-family", load)
        .unwrap()
        .unwrap();
    read_operation::memo_prepared(&c, "evict", || {
        Ok(Some(ReadValue::with_size_bound(Value::Null, 4)))
    })
    .unwrap();
    assert_eq!(read_operation::retained_cache(&c), (1, 4));
    let reloaded = read_operation::memo_prepared(&c, "test-family", load)
        .unwrap()
        .unwrap();
    assert_eq!(loads.get(), 2);
    assert!(!std::ptr::eq(
        held.family_encoding().unwrap(),
        reloaded.family_encoding().unwrap()
    ));
    assert_eq!(held, reloaded);
    operation.finish(&c, Ok(())).unwrap();

    let operation = Operation::begin(&c, &p, Instant::now()).unwrap();
    assert_eq!(read_operation::retained_cache(&c), (0, 0));
    let fresh = read_operation::memo_prepared(&c, "test-family", load)
        .unwrap()
        .unwrap();
    assert_eq!(loads.get(), 3);
    assert!(!std::ptr::eq(
        held.family_encoding().unwrap(),
        fresh.family_encoding().unwrap()
    ));
    assert_eq!(
        held.family_encoding().unwrap().digest(),
        fresh.family_encoding().unwrap().digest()
    );
    operation.finish(&c, Ok(())).unwrap();
}

#[test]
fn zero_rows_exact_and_one_short_retention_return_valid_uncached_carriers() {
    let value = toy();
    let wire = value.encoded_bytes().unwrap();
    let total = wire
        .checked_add(value.family_encoding().unwrap().retained_bytes().unwrap())
        .unwrap();
    for (rows, cap, retained) in [(0, total, false), (1, total, true), (1, total - 1, false)] {
        let c = Connection::open_in_memory().unwrap();
        let mut p = profile();
        p.query_rows = rows;
        p.limits.bytes = cap;
        assert!(wire <= p.limits.bytes);
        let operation = Operation::begin(&c, &p, Instant::now()).unwrap();
        let loads = Cell::new(0);
        let load = || {
            loads.set(loads.get() + 1);
            Ok(Some(toy()))
        };
        let first = read_operation::memo_prepared(&c, "test-family", load)
            .unwrap()
            .unwrap();
        let next = read_operation::memo_prepared(&c, "test-family", load)
            .unwrap()
            .unwrap();
        assert_eq!(loads.get(), if retained { 1 } else { 2 });
        assert_eq!(
            read_operation::retained_cache(&c),
            if retained { (1, total) } else { (0, 0) }
        );
        assert_eq!(
            first.family_encoding().unwrap().digest(),
            next.family_encoding().unwrap().digest()
        );
        assert_eq!(
            std::ptr::eq(
                first.family_encoding().unwrap(),
                next.family_encoding().unwrap()
            ),
            retained
        );
        operation.finish(&c, Ok(())).unwrap();
    }
}

#[test]
fn measured_warm_lookup_obeys_zero_exact_short_and_latched_work() {
    let c = Connection::open_in_memory().unwrap();
    let p = profile();
    let operation = Operation::begin(&c, &p, Instant::now()).unwrap();
    read_operation::memo_prepared(&c, "test-family", || Ok(Some(toy()))).unwrap();
    let before = read_operation::remaining_work(&c);
    read_operation::memo_prepared(&c, "test-family", || panic!("warm loader")).unwrap();
    let cost = before
        .checked_sub(read_operation::remaining_work(&c))
        .unwrap();
    assert!(cost > 0);
    operation.finish(&c, Ok(())).unwrap();
    for allowed in [0, cost - 1, cost] {
        let operation = Operation::begin(&c, &p, Instant::now()).unwrap();
        let held = read_operation::memo_prepared(&c, "test-family", || Ok(Some(toy())))
            .unwrap()
            .unwrap();
        let remaining = read_operation::remaining_work(&c);
        read_operation::step(&c, remaining.checked_sub(allowed).unwrap()).unwrap();
        let result = read_operation::memo_prepared(&c, "test-family", || panic!("warm loader"));
        if allowed == cost {
            let warm = result.unwrap().unwrap();
            assert!(std::ptr::eq(
                held.family_encoding().unwrap(),
                warm.family_encoding().unwrap()
            ));
            assert_eq!(read_operation::remaining_work(&c), 0);
        } else {
            assert!(matches!(result, Err(Error("RESOURCE_LIMIT"))));
        }
        // Holding computational metadata does not renew an exhausted operation.
        assert_eq!(read_operation::step(&c, 1), Err(Error("RESOURCE_LIMIT")));
        assert!(matches!(
            read_operation::memo_prepared(&c, "test-family", || panic!("stopped loader")),
            Err(Error("RESOURCE_LIMIT"))
        ));
        assert_eq!(operation.finish(&c, Ok(())), Err(Error("RESOURCE_LIMIT")));
    }
}

#[test]
fn failed_missing_and_unwound_loads_leave_no_prepared_fake_entry() {
    let c = Connection::open_in_memory().unwrap();
    let p = profile();
    let operation = Operation::begin(&c, &p, Instant::now()).unwrap();
    let failed = read_operation::memo_prepared(&c, "test-family", || Err(Error("CORRUPT_STORE")));
    assert!(matches!(failed, Err(Error("CORRUPT_STORE"))));
    assert!(
        read_operation::memo_prepared(&c, "test-family", || Ok(None))
            .unwrap()
            .is_none()
    );
    let unwound = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ =
            read_operation::memo_prepared(&c, "test-family", || panic!("test-only loader unwind"));
    }));
    assert!(unwound.is_err());
    assert_eq!(read_operation::retained_cache(&c), (0, 0));
    let recovered = read_operation::memo_prepared(&c, "test-family", || Ok(Some(toy())))
        .unwrap()
        .unwrap();
    assert_eq!(*recovered, toy_body());
    operation.finish(&c, Ok(())).unwrap();
}

#[test]
fn retained_body_plus_metadata_overflow_refuses_without_cache_insertion() {
    let c = Connection::open_in_memory().unwrap();
    let p = profile();
    let operation = Operation::begin(&c, &p, Instant::now()).unwrap();
    // Deliberately invalid computational bound to exercise checked addition;
    // never produced by native family read and never evidence of authority.
    let overflow = ReadValue::with_family_encoding(
        Value::Null,
        usize::MAX,
        FamilyEncoding {
            digest: "sha256:toy-only".into(),
        },
    );
    let refused = match overflow {
        Err(error) => Err(error),
        Ok(value) => read_operation::memo_prepared(&c, "overflow", || Ok(Some(value))).map(|_| ()),
    };
    assert_eq!(refused, Err(Error("RESOURCE_LIMIT")));
    assert_eq!(read_operation::retained_cache(&c), (0, 0));
    operation.finish(&c, Ok(())).unwrap();
}

/// Genuine native fixture hook: no writer APIs, no reader kept across campaigns,
/// no deadline sleeps or profile changes. Caller has dropped its old Snapshot.
pub(in crate::workspace) fn check(store: &Store<'_>, initial: &WorkflowInitialView, path: &str) {
    let c = &store.connection;
    let p = store.profile;
    let before = task_proposals::controls::image(c);
    let header = std::fs::read(store.root.path("format.json")).unwrap();
    let operation = Operation::begin(c, p, Instant::now()).unwrap();
    let pair = (|| {
        let cold = read(c, p, initial, path)?.ok_or(Error("CORRUPT_STORE"))?;
        let warm = read(c, p, initial, path)?.ok_or(Error("CORRUPT_STORE"))?;
        Ok((cold, warm))
    })();
    let (cold, warm) = operation.finish(c, pair).unwrap();
    // Independent full encoding is an oracle AFTER the native operation ends,
    // not hidden uncharged work inside the measured product path.
    let bytes = identity::canonical(&cold, p.limits).unwrap();
    assert_eq!(cold.encoded_bytes().unwrap(), bytes.len());
    assert_eq!(
        cold.family_encoding().unwrap().digest(),
        identity::blob_digest(&bytes)
    );
    assert!(std::ptr::eq(
        cold.family_encoding().unwrap(),
        warm.family_encoding().unwrap()
    ));
    assert!(std::ptr::eq::<Value>(&*cold, &*warm));

    let collector = initial["task_commands"]["collector"].as_str().unwrap();
    let operation = Operation::begin(c, p, Instant::now()).unwrap();
    let admission = runtime_admissions::load(c, p, collector);
    let admission = operation.finish(c, admission).unwrap().unwrap();
    let command = &admission["command"];
    let definition = &initial["construction"]["definition"];
    let task = flow_model::task_context::select_task(definition, "collector", p.limits).unwrap();
    let binding = &task["bindings"]["b"];
    let candidate = &command["arguments"]["input_collections"]["b"];
    let mut wrong = candidate.clone();
    wrong["family_digest"] = format!("sha256:{}", "0".repeat(64)).into();
    if wrong["family_digest"] == candidate["family_digest"] {
        wrong["family_digest"] = format!("sha256:{}", "1".repeat(64)).into();
    }
    let cut = admission["committed_sequence"]
        .as_str()
        .unwrap()
        .parse::<i64>()
        .unwrap();
    let operation = Operation::begin(c, p, Instant::now()).unwrap();
    let gates = (|| {
        // Positive identical command/binding/cut establishes all earlier gates.
        let positive =
            collection_inputs::prepare(c, p, command, definition, "b", binding, candidate, cut)?;
        drop(positive);
        // Native read is still invoked by prepare; this deliberately warm case
        // must compare the actual candidate, not a retained admission proof.
        let negative =
            collection_inputs::prepare(c, p, command, definition, "b", binding, &wrong, cut);
        assert!(matches!(negative, Err(Error("INPUT_COLLECTION_MISMATCH"))));
        Ok(())
    })();
    operation.finish(c, gates).unwrap();

    // Cold exact-length projection digest fault: previous metadata is held but
    // cannot hide physical corruption in a NEW operation. Rollback-only fault.
    let command_id = cold["command_id"].as_str().unwrap();
    let original_digest = cold.family_encoding().unwrap().digest();
    let fault = if original_digest == format!("sha256:{}", "0".repeat(64)) {
        format!("sha256:{}", "1".repeat(64))
    } else {
        format!("sha256:{}", "0".repeat(64))
    };
    c.execute_batch("SAVEPOINT family_encoding_fault").unwrap();
    assert_eq!(c.execute(
        "UPDATE read_projection_versions SET body_digest=?1 WHERE projection_name=?2 AND projection_version='1' AND entity_key=?3",
        params![fault, PROJECTION, command_id],
    ).unwrap(), 1);
    let fault_image = task_proposals::controls::image(c);
    let operation = Operation::begin(c, p, Instant::now()).unwrap();
    let refused = read(c, p, initial, path);
    let refused = operation.finish(c, refused);
    let after_refusal = task_proposals::controls::image(c);
    c.execute_batch("ROLLBACK TO family_encoding_fault; RELEASE family_encoding_fault")
        .unwrap();
    assert!(matches!(refused, Err(Error("CORRUPT_STORE"))));
    assert_eq!(after_refusal, fault_image);
    assert_eq!(task_proposals::controls::image(c), before);
    assert_eq!(
        std::fs::read(store.root.path("format.json")).unwrap(),
        header
    );
    assert_eq!(cold.family_encoding().unwrap().digest(), original_digest);
}
