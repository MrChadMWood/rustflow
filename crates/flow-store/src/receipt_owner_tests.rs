//! Completed owner metadata ownership, not allocator or SQLite-buffer measurement.
use super::*;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct OwnerMetadata {
    frames: usize,
    owned_text_bytes: usize,
}

thread_local! {
    static OWNER_METADATA: Cell<Option<OwnerMetadata>> = const { Cell::new(None) };
}

struct OwnerObservation;
impl OwnerObservation {
    fn arm() -> Self {
        OWNER_METADATA.with(|value| {
            assert!(value.get().is_none());
            value.set(Some(OwnerMetadata::default()));
        });
        Self
    }

    fn get(&self) -> OwnerMetadata {
        OWNER_METADATA.with(|value| value.get().unwrap())
    }
}

impl Drop for OwnerObservation {
    fn drop(&mut self) {
        OWNER_METADATA.with(Cell::take);
    }
}

pub(super) fn observe(owned_text_bytes: usize) {
    OWNER_METADATA.with(|value| {
        if let Some(mut stats) = value.get() {
            stats.frames += 1;
            stats.owned_text_bytes += owned_text_bytes;
            value.set(Some(stats));
        }
    });
}

#[test]
fn receipt_fact_owner_large_text_has_no_owned_export_both_routes() {
    for prepared in [false, true] {
        let (_scratch, p, root) = fixture();
        let mut store = Store::open(&root, &p).unwrap();
        let registered = register(&mut store);
        let c = &store.connection;
        let large = "x".repeat(65537);
        c.execute(
            "UPDATE facts SET incarnation=?2 WHERE sequence=?1",
            params![registered.sequence, large],
        )
        .unwrap();
        let observation = OwnerObservation::arm();
        let writes = c.total_changes();
        let header = state(c).unwrap();
        let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
        assert_eq!(
            operation.finish(c, receipt(c, &p, &registered, prepared)),
            Err(Error("CORRUPT_STORE"))
        );
        eprintln!(
            "receipt_fact_owner prepared={prepared} stored_bytes={} metadata={:?}",
            large.len(),
            observation.get()
        );
        assert_eq!(
            observation.get(),
            OwnerMetadata {
                frames: 1,
                owned_text_bytes: 0
            }
        );
        assert_eq!(c.total_changes(), writes);
        assert_eq!(state(c).unwrap(), header);
        c.execute(
            "UPDATE facts SET incarnation=?2 WHERE sequence=?1",
            params![
                registered.sequence,
                registered.receipt["incarnation"].as_str().unwrap()
            ],
        )
        .unwrap();
        let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
        assert_eq!(
            operation
                .finish(c, receipt(c, &p, &registered, prepared))
                .unwrap(),
            registered.receipt
        );
    }
}

#[test]
fn receipt_fact_owner_preserves_utf8_and_final_field_refusals_both_routes() {
    for prepared in [false, true] {
        for scenario in [
            "utf8",
            "utf8_intent",
            "intent",
            "owner_null",
            "owner_number",
            "generation",
            "generation_number",
            "sequence",
            "sequence_number",
        ] {
            let (_scratch, p, root) = fixture();
            let mut store = Store::open(&root, &p).unwrap();
            let registered = register(&mut store);
            let c = &store.connection;
            let mut body = registered.receipt.clone();
            match scenario {
                "utf8" => {}
                "utf8_intent" | "intent" => body["intent_id"] = event_id("command").unwrap().into(),
                "owner_null" => body["incarnation"] = Value::Null,
                "owner_number" => body["incarnation"] = 1.into(),
                "generation" => body["owner_generation"] = "999999".into(),
                "generation_number" => body["owner_generation"] = 1.into(),
                "sequence" => body["committed_sequence"] = "999999".into(),
                "sequence_number" => body["committed_sequence"] = registered.sequence.into(),
                _ => unreachable!(),
            }
            let bytes = canonical(&body, &p).unwrap();
            c.execute(
                "UPDATE intents SET receipt_body=?2,receipt_digest=?3 WHERE intent_id=?1",
                params![registered.intent, bytes, identity::blob_digest(&bytes)],
            )
            .unwrap();
            if scenario.starts_with("utf8") {
                c.execute(
                    "UPDATE facts SET incarnation=CAST(?2 AS TEXT) WHERE sequence=?1",
                    params![registered.sequence, vec![0xff_u8; 65537]],
                )
                .unwrap();
            }
            let observation = OwnerObservation::arm();
            let writes = c.total_changes();
            let header = state(c).unwrap();
            let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
            let expected = if scenario.starts_with("utf8") {
                Error("STORAGE_IO")
            } else {
                Error("CORRUPT_STORE")
            };
            assert_eq!(
                operation.finish(c, receipt(c, &p, &registered, prepared)),
                Err(expected),
                "prepared={prepared} scenario={scenario}"
            );
            assert_eq!(
                observation.get(),
                OwnerMetadata {
                    frames: usize::from(!scenario.starts_with("utf8")),
                    owned_text_bytes: 0
                }
            );
            assert_eq!(c.total_changes(), writes);
            assert_eq!(state(c).unwrap(), header);
        }
    }
}

#[test]
fn receipt_fact_owner_decode_remains_after_body_and_exact_field_gates() {
    for prepared in [false, true] {
        for scenario in [
            "request",
            "body_limit",
            "digest",
            "hash",
            "json",
            "canonical",
            "fields",
            "unknown",
        ] {
            let (_scratch, p, root) = fixture();
            let mut store = Store::open(&root, &p).unwrap();
            let mut registered = register(&mut store);
            let c = &store.connection;
            c.execute(
                "UPDATE facts SET incarnation=CAST(?2 AS TEXT) WHERE sequence=?1",
                params![registered.sequence, vec![0xff_u8; 65537]],
            )
            .unwrap();
            let mut bounded = flow_model::profile::parse(
                include_bytes!("../../../profiles/candidates/builder-linux.json"),
                true,
            )
            .unwrap();
            let body = match scenario {
                "json" => b"{".to_vec(),
                "canonical" => [b" ".as_slice(), &registered.body].concat(),
                "fields" => b"{}".to_vec(),
                _ => registered.body.clone(),
            };
            let digest = match scenario {
                "digest" => "x".repeat(72),
                "hash" => "x".repeat(71),
                _ => identity::blob_digest(&body),
            };
            c.execute(
                "UPDATE intents SET receipt_body=?2,receipt_digest=?3 WHERE intent_id=?1",
                params![registered.intent, body, digest],
            )
            .unwrap();
            let expected = match scenario {
                "request" => {
                    registered.request = identity::blob_digest(b"different request");
                    Error("INTENT_COLLISION")
                }
                "body_limit" => {
                    bounded.limits.bytes = registered.body.len() - 1;
                    Error("RESOURCE_LIMIT")
                }
                "json" => json::parse(b"{", p.limits).unwrap_err(),
                _ => Error("CORRUPT_STORE"),
            };
            if scenario == "unknown" {
                c.execute(
                    "UPDATE intents SET operation='unknown' WHERE intent_id=?1",
                    [&registered.intent],
                )
                .unwrap();
            }
            assert_ne!(expected, Error("STORAGE_IO"));
            let observation = OwnerObservation::arm();
            let writes = c.total_changes();
            let operation = read_operation::Operation::begin(c, &bounded, Instant::now()).unwrap();
            let result = if prepared && scenario == "unknown" {
                lookup_registration_receipt(
                    c,
                    &registered.intent,
                    Ok(registered.request.clone()),
                    "unknown",
                    registered.sequence,
                    &bounded,
                )
            } else {
                receipt(c, &bounded, &registered, prepared)
            };
            assert_eq!(
                operation.finish(c, result),
                Err(expected),
                "prepared={prepared} scenario={scenario}"
            );
            assert_eq!(observation.get(), OwnerMetadata::default());
            assert_eq!(c.total_changes(), writes);
        }
    }
}
