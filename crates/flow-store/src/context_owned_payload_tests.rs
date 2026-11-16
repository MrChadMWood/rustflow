//! Payload ownership is separate from native validation and admission.
use super::*;
use std::{cell::Cell, path::PathBuf, time::Instant};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Buffers {
    array: usize,
    capacity: usize,
    text: usize,
}

thread_local! {
    static OBSERVATION: Cell<Option<Option<Buffers>>> = const { Cell::new(None) };
}

struct ObservationCleanup;

impl Drop for ObservationCleanup {
    fn drop(&mut self) {
        OBSERVATION.with(Cell::take);
    }
}

fn buffers(payload: &Value) -> Buffers {
    let path = payload["path"].as_array().unwrap();
    Buffers {
        array: path.as_ptr() as usize,
        capacity: path.capacity(),
        text: path[1].as_str().unwrap().as_ptr() as usize,
    }
}

pub(super) fn observe_payload(payload: &Value) {
    OBSERVATION.with(|observation| {
        if observation.get().is_some() {
            observation.set(Some(Some(buffers(payload))));
        }
    });
}

#[test]
fn owned_content_envelope_preserves_wire_fields_and_owned_buffers() {
    let p = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    let mut array = Vec::with_capacity(64);
    array.push(Value::String("owned\n\"é".into()));
    array.push(Value::Null);
    let payloads = [
        Value::Null,
        true.into(),
        7.into(),
        "owned\n\"é".into(),
        Value::Array(array),
        object!({"nested":{"missing_is_not_null":null}}),
    ];
    for payload in payloads {
        let array_buffer = payload
            .as_array()
            .map(|items| (items.as_ptr() as usize, items.capacity()));
        let text_buffer = payload.as_str().map(|text| text.as_ptr() as usize);
        // This is an envelope-only oracle. Arbitrary payload shapes here do not
        // authorize native registration or replace subsequent kind validation.
        let id = format!("asset_key:sha256:{}", "a".repeat(64));
        let expected = object!({"schema_version":1,"record_type":"asset_key","record_id":id,"payload":payload});
        let actual = owned_content_record("asset_key", &id, payload);
        assert_eq!(actual, expected);
        assert_eq!(actual.as_object().unwrap().len(), 4);
        assert!(actual.get("payload").is_some());
        assert_eq!(
            canonical(&actual, &p).unwrap(),
            canonical(&expected, &p).unwrap()
        );
        assert_eq!(
            actual["payload"]
                .as_array()
                .map(|items| (items.as_ptr() as usize, items.capacity())),
            array_buffer
        );
        assert_eq!(
            actual["payload"]
                .as_str()
                .map(|text| text.as_ptr() as usize),
            text_buffer
        );
    }
}

#[test]
fn cold_context_envelope_retains_decoded_payload_buffers_in_both_read_orders() {
    let _observation_cleanup = ObservationCleanup;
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
            "context-owned-payload-{}",
            event_id("command").unwrap()
        ));
    initialize(&root, &event_id("command").unwrap(), &p).unwrap();
    let mut store = Store::open(&root, &p).unwrap();
    let record = flow_model::asset::AssetPayload::parse(
        "asset_key",
        &object!({"namespace":"ownership","path":["owned", "x".repeat(2048)]}),
        p.limits,
    )
    .unwrap()
    .record(p.limits)
    .unwrap();
    store
        .register_asset_record(&store.stamp(), &event_id("command").unwrap(), &record)
        .unwrap();
    let header = state(&store.connection).unwrap();
    let cut = header["last_sequence"]
        .as_str()
        .unwrap()
        .parse::<i64>()
        .unwrap();
    let writes = store.connection.total_changes();
    for ordinary_first in [false, true] {
        let operation =
            read_operation::Operation::begin(&store.connection, &p, Instant::now()).unwrap();
        let budget = read_operation::remaining_work(&store.connection);
        OBSERVATION.with(|observation| observation.set(Some(None)));
        let load = |ordinary| {
            if ordinary {
                read(
                    &store.connection,
                    &p,
                    &store.stamp(),
                    cut,
                    record["record_id"].as_str().unwrap(),
                    Kind::Asset("asset_key"),
                )
            } else {
                read_asset_view(
                    &store.connection,
                    &p,
                    &store.stamp(),
                    cut,
                    record["record_id"].as_str().unwrap(),
                    "asset_key",
                )
            }
        };
        let loaded = load(ordinary_first).unwrap();
        let work = budget - read_operation::remaining_work(&store.connection);
        let observed = OBSERVATION
            .with(Cell::take)
            .flatten()
            .expect("cold decode must reach envelope construction");
        assert_eq!(&*loaded, &record);
        eprintln!(
            "context_owned_payload ordinary_first={ordinary_first} cold_work={work} wire_bytes={}",
            canonical(&record, &p).unwrap().len()
        );
        assert_eq!(
            buffers(&loaded["payload"]),
            observed,
            "envelope must retain the parsed array and string allocations"
        );
        OBSERVATION.with(|observation| observation.set(Some(None)));
        let warm = load(!ordinary_first).unwrap();
        assert_eq!(OBSERVATION.with(Cell::take), Some(None));
        assert_eq!(buffers(&warm["payload"]), observed);
        assert_eq!(&*warm, &record);
        drop(warm);
        drop(loaded);
        operation.finish(&store.connection, Ok(())).unwrap();
        assert_eq!(store.connection.total_changes(), writes);
        assert_eq!(state(&store.connection).unwrap(), header);
    }
}
