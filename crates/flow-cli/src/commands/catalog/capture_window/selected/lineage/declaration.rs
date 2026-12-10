//! Bounded orders JobEvent profile. The exact event is safe to detach and
//! lets the browser recheck the declaration digest, including its field map.
use super::{Error, UNAVAILABLE, blob_digest};
use flow_model::{
    observation::{Budget, event::parse_standard},
    profile,
};
use serde_json::{Value, json};

pub(super) const LIMIT: u64 = 4096;
const PRODUCER: &str = "urn:rustflow:orders-merge";
const COLUMN_LINEAGE: &str = "https://openlineage.io/spec/facets/1-2-0/ColumnLineageDatasetFacet.json#/$defs/ColumnLineageDatasetFacet";

pub(super) fn read(bytes: &[u8], pin: &str) -> Result<Value, Error> {
    if blob_digest(bytes) != pin {
        return Err(UNAVAILABLE);
    }
    // As in the private consumer Definition fixture, require declared
    // JobEvent lineage using the existing pinned OpenLineage reader.
    let profile = profile::parse(
        include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../profiles/candidates/builder-linux.json"
        )),
        true,
    )
    .map_err(|_| UNAVAILABLE)?;
    let mut budget = Budget::new(&profile).map_err(|_| UNAVAILABLE)?;
    let event = parse_standard(bytes, &mut budget).map_err(|_| UNAVAILABLE)?;
    let summary = event
        .indexed_summary(&mut budget)
        .map_err(|_| UNAVAILABLE)?;
    let standard = &summary["standard_event"];
    if standard["family"] != "JobEvent" || standard["lineage"]["kind"] != "declared" {
        return Err(UNAVAILABLE);
    }
    let event: Value = serde_json::from_slice(bytes).map_err(|_| UNAVAILABLE)?;
    let sources = event
        .pointer("/outputs/0/facets/columnLineage/fields/body/inputFields")
        .and_then(Value::as_array)
        .ok_or(UNAVAILABLE)?;
    let fields: Vec<_> = sources
        .iter()
        .map(|source| source["field"].as_str())
        .collect::<Option<_>>()
        .ok_or(UNAVAILABLE)?;
    if fields.is_empty()
        || fields
            .iter()
            .any(|field| !["order", "quantity", "seq"].contains(field))
        || !fields.windows(2).all(|pair| pair[0] < pair[1])
    {
        return Err(UNAVAILABLE);
    }
    let input_fields: Vec<_> = fields
        .iter()
        .map(|field| {
            json!({
                "namespace": "rustflow.orders-landing", "name": "orders", "field": field,
                "transformations": [{"type": "DIRECT", "subtype": "TRANSFORMATION"}],
            })
        })
        .collect();
    let allowed = json!({
        "schemaURL": "https://openlineage.io/spec/2-0-2/OpenLineage.json",
        "producer": PRODUCER,
        "eventTime": event["eventTime"],
        "job": {"namespace": "rustflow.orders-merge", "name": "initial-load"},
        "inputs": [{"namespace": "rustflow.orders-landing", "name": "orders"}],
        "outputs": [{
            "namespace": "rustflow.orders-target", "name": "orders",
            "facets": {"columnLineage": {
                "_producer": PRODUCER, "_schemaURL": COLUMN_LINEAGE,
                "fields": {"body": {"inputFields": input_fields}}
            }}
        }],
    });
    // Canonical allowlisted bytes are the exact owner-pinned evidence. No
    // free-text description, SQL facet, or unknown properties enter the view.
    if serde_json::to_vec(&allowed).map_err(|_| UNAVAILABLE)? != bytes {
        return Err(UNAVAILABLE);
    }
    Ok(json!({"confidence": "reported", "event": event}))
}
