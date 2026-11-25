//! Metadata ownership does not replace receipt authentication.
use super::*;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Metadata {
    frames: usize,
    owned_text_bytes: usize,
}

thread_local! {
    static METADATA: Cell<Option<Metadata>> = const { Cell::new(None) };
}

struct MetadataObservation;
impl MetadataObservation {
    fn arm() -> Self {
        METADATA.with(|value| {
            assert!(value.get().is_none());
            value.set(Some(Metadata::default()));
        });
        Self
    }
    fn reset(&self) {
        METADATA.with(|value| value.set(Some(Metadata::default())));
    }
    fn get(&self) -> Metadata {
        METADATA.with(|value| value.get().unwrap())
    }
}
impl Drop for MetadataObservation {
    fn drop(&mut self) {
        METADATA.with(Cell::take);
    }
}

pub(super) fn observe(_meta: &ReceiptMeta) {
    // The metadata representation has only scalar values and static field
    // contracts. This is retained-frame ownership, not allocator traffic.
    METADATA.with(|value| {
        if let Some(mut stats) = value.get() {
            assert!(!std::mem::needs_drop::<ReceiptMeta>());
            stats.frames += 1;
            value.set(Some(stats));
        }
    });
}

#[test]
fn receipt_operation_dispatch_retains_all_existing_field_contracts() {
    assert_eq!(
        ReceiptOperation::decode("commit_construction"),
        ReceiptOperation::Construction
    );
    assert_eq!(
        ReceiptOperation::decode("admit_task"),
        ReceiptOperation::Fields(runtime_admissions::FIELDS)
    );
    for operation in [
        "register_definition",
        "register_environment",
        "register_source_snapshot",
        "register_task_execution_policy",
        "register_source_capture_policy",
        "register_asset_record",
        "register_native_check_contract",
        "register_native_check_evidence",
        "register_publication_policy",
        "register_source_map",
    ] {
        assert_eq!(
            ReceiptOperation::decode(operation),
            ReceiptOperation::Fields(&[
                "intent_id",
                "record_id",
                "incarnation",
                "owner_generation",
                "committed_sequence",
            ])
        );
    }
    for operation in [
        "activate_publication_policy",
        "prepare_publication",
        "accept_publication",
    ] {
        assert_eq!(
            ReceiptOperation::decode(operation),
            ReceiptOperation::Fields(&[
                "intent_id",
                "incarnation",
                "owner_generation",
                "committed_sequence",
                "candidate_id",
                "root_id",
                "policy_id",
                "parent_event",
                "validation_id",
                "check_ids",
                "checks",
                "event_id",
                "scope",
            ])
        );
    }
    assert_eq!(
        ReceiptOperation::decode("approve_trusted_compile"),
        ReceiptOperation::Fields(&[
            "intent_id",
            "record_id",
            "approval_digest",
            "subject",
            "validity_policy_id",
            "incarnation",
            "owner_generation",
            "committed_sequence",
        ])
    );
    assert_eq!(
        ReceiptOperation::decode("register_plan_request"),
        ReceiptOperation::Fields(&[
            "intent_id",
            "request_id",
            "request_digest",
            "incarnation",
            "owner_generation",
            "committed_sequence",
        ])
    );
    assert_eq!(
        ReceiptOperation::decode("init"),
        ReceiptOperation::Fields(&[
            "intent_id",
            "workspace_id",
            "incarnation",
            "genesis_event_id",
            "candidate_id",
            "committed_sequence",
            "owner_generation",
        ])
    );
    for unknown in [
        String::new(),
        "register_asset_record\0".into(),
        "x".repeat(65537),
        "é".repeat(32769),
    ] {
        assert_eq!(
            ReceiptOperation::decode(&unknown),
            ReceiptOperation::Unknown
        );
    }
    fn is_copy<T: Copy>() {}
    is_copy::<ReceiptOperation>();
    is_copy::<ReceiptMeta>();
}

#[test]
fn unknown_receipt_operation_remains_after_request_body_hash_and_json_gates() {
    for prepared in [false, true] {
        for scenario in [
            "request",
            "body",
            "digest",
            "hash",
            "json",
            "canonical",
            "unknown",
        ] {
            let (_scratch, p, root) = fixture();
            let mut store = Store::open(&root, &p).unwrap();
            let mut registered = register(&mut store);
            let c = &store.connection;
            let body = match scenario {
                "json" => b"{".to_vec(),
                "canonical" => [b" ".as_slice(), &registered.body].concat(),
                _ => registered.body.clone(),
            };
            let digest = match scenario {
                "digest" => "x".repeat(72),
                "hash" => "x".repeat(71),
                _ => identity::blob_digest(&body),
            };
            let operation_name = "x".repeat(65537);
            c.execute(
            "UPDATE intents SET operation=?2,receipt_body=?3,receipt_digest=?4 WHERE intent_id=?1",
            params![registered.intent, operation_name, body, digest],
        )
        .unwrap();
            let mut bounded = flow_model::profile::parse(
                include_bytes!("../../../profiles/candidates/builder-linux.json"),
                true,
            )
            .unwrap();
            let expected = match scenario {
                "request" => {
                    registered.request = identity::blob_digest(b"mismatch");
                    Error("INTENT_COLLISION")
                }
                "body" => {
                    bounded.limits.bytes = registered.body.len() - 1;
                    Error("RESOURCE_LIMIT")
                }
                "json" => {
                    let error = json::parse(b"{", p.limits).unwrap_err();
                    assert_ne!(error, Error("CORRUPT_STORE"));
                    error
                }
                _ => Error("CORRUPT_STORE"),
            };
            let observation = MetadataObservation::arm();
            let exports = Observation::arm();
            let writes = c.total_changes();
            let operation = read_operation::Operation::begin(c, &bounded, Instant::now()).unwrap();
            let result = if prepared {
                lookup_registration_receipt(
                    c,
                    &registered.intent,
                    Ok(registered.request.clone()),
                    &operation_name,
                    registered.sequence,
                    &bounded,
                )
            } else {
                receipt(c, &bounded, &registered, false)
            };
            assert_eq!(
                operation.finish(c, result),
                Err(expected),
                "prepared={prepared} scenario={scenario}"
            );
            assert_eq!(
                observation.get(),
                Metadata {
                    frames: usize::from(!(prepared && scenario == "request")),
                    owned_text_bytes: 0
                }
            );
            let expected_exports = if matches!(scenario, "request" | "body" | "digest") {
                Exports::default()
            } else {
                Exports {
                    bodies: 1,
                    body_bytes: body.len(),
                    digests: 1,
                    digest_bytes: 71,
                }
            };
            assert_eq!(exports.get(), expected_exports, "{scenario}");
            assert_eq!(c.total_changes(), writes);
        }
    }
}

#[test]
fn borrowed_receipt_metadata_preserves_utf8_decode_and_route_priority() {
    for prepared in [false, true] {
        for scenario in [
            "request_utf8",
            "operation_utf8",
            "operation_utf8_request",
            "operation_utf8_body",
        ] {
            let (_scratch, p, root) = fixture();
            let mut store = Store::open(&root, &p).unwrap();
            let mut registered = register(&mut store);
            let c = &store.connection;
            let mut bytes = vec![b'x'; 65537];
            bytes[65536] = 0xff;
            let statement = if scenario == "request_utf8" {
                "UPDATE intents SET request_digest=CAST(?2 AS TEXT) WHERE intent_id=?1"
            } else {
                "UPDATE intents SET operation=CAST(?2 AS TEXT) WHERE intent_id=?1"
            };
            c.execute(statement, params![registered.intent, bytes])
                .unwrap();
            let mut bounded = flow_model::profile::parse(
                include_bytes!("../../../profiles/candidates/builder-linux.json"),
                true,
            )
            .unwrap();
            if scenario.ends_with("request") {
                registered.request = identity::blob_digest(b"different");
            }
            if scenario.ends_with("body") {
                bounded.limits.bytes = registered.body.len() - 1;
            }
            let expected = if !prepared {
                Error("STORAGE_IO")
            } else if scenario == "request_utf8" {
                Error("INTENT_COLLISION")
            } else {
                Error("CORRUPT_STORE")
            };
            let observation = MetadataObservation::arm();
            let exports = Observation::arm();
            let writes = c.total_changes();
            let operation = read_operation::Operation::begin(c, &bounded, Instant::now()).unwrap();
            assert_eq!(
                operation.finish(c, receipt(c, &bounded, &registered, prepared)),
                Err(expected),
                "prepared={prepared} scenario={scenario}"
            );
            assert_eq!(observation.get(), Metadata::default());
            assert_eq!(exports.get(), Exports::default());
            assert_eq!(c.total_changes(), writes);
        }
    }
}

#[test]
fn receipt_metadata_large_scalars_reach_heap_free_metadata_without_owned_text() {
    let (_scratch, p, root) = fixture();
    let mut store = Store::open(&root, &p).unwrap();
    let registered = register(&mut store);
    let c = &store.connection;
    let observation = MetadataObservation::arm();
    for field in ["request", "operation", "both"] {
        let request = if field == "operation" {
            registered.request.clone()
        } else {
            "x".repeat(65537)
        };
        let operation_name = if field == "request" {
            "register_asset_record".to_owned()
        } else {
            "x".repeat(65537)
        };
        c.execute(
            "UPDATE intents SET request_digest=?2,operation=?3 WHERE intent_id=?1",
            params![registered.intent, request, operation_name],
        )
        .unwrap();
        observation.reset();
        let writes = c.total_changes();
        let header = state(c).unwrap();
        let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
        let result = receipt(c, &p, &registered, false);
        let expected = if field == "operation" {
            Error("CORRUPT_STORE")
        } else {
            Error("INTENT_COLLISION")
        };
        assert_eq!(operation.finish(c, result), Err(expected));
        eprintln!(
            "receipt_metadata field={field} request_bytes={} operation_bytes={} observation={:?}",
            request.len(),
            operation_name.len(),
            observation.get()
        );
        assert_eq!(
            observation.get(),
            Metadata {
                frames: 1,
                owned_text_bytes: 0
            }
        );
        assert!(!std::mem::needs_drop::<ReceiptMeta>());
        assert_eq!(c.total_changes(), writes);
        assert_eq!(state(c).unwrap(), header);
    }
    c.execute(
        "UPDATE intents SET request_digest=?2,operation='register_asset_record' WHERE intent_id=?1",
        params![registered.intent, registered.request],
    )
    .unwrap();
    for prepared in [false, true] {
        observation.reset();
        let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
        assert_eq!(
            operation
                .finish(c, receipt(c, &p, &registered, prepared))
                .unwrap(),
            registered.receipt
        );
        assert_eq!(
            observation.get(),
            Metadata {
                frames: 1,
                owned_text_bytes: 0
            }
        );
    }
}
