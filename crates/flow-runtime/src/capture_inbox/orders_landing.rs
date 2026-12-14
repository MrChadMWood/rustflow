//! Exact reader and fixed normalization for an already verified stock landing.

use crate::orders_snapshot::{Change, V1, V2, schema};
use flow_model::identity::blob_digest;
use flow_store::destination_inbox::orders::{Batch, Order, ReaderPins};

/// Exact compiled reader pin for each historical stock landing schema.
pub fn orders_inbox_reader(schema_pin: &str) -> Option<(&'static str, String)> {
    let name = if schema_pin == schema(&V1) {
        "orders-v1"
    } else if schema_pin == schema(&V2) {
        "orders-v2"
    } else {
        return None;
    };
    Some((
        name,
        blob_digest(
            format!("rustflow/orders-inbox-nullable-currency/v1\0{name}\0{schema_pin}").as_bytes(),
        ),
    ))
}

pub(super) fn normalize(bytes: &[u8], pins: &ReaderPins) -> Option<Batch> {
    let (name, expected) = orders_inbox_reader(&pins.source_schema)?;
    if expected != pins.reader {
        return None;
    }
    let changes: Vec<Change> = serde_json::from_slice(bytes).ok()?;
    if changes.is_empty()
        || serde_json::to_vec(&changes).ok()? != bytes
        || changes[0].seq == 0
        || changes.windows(2).any(|pair| pair[0].seq >= pair[1].seq)
        || (name == "orders-v1" && changes.iter().any(|change| change.currency.is_some()))
    {
        return None;
    }
    Some(Batch {
        pins: pins.clone(),
        rows: changes
            .into_iter()
            .map(|change| Order {
                sequence: change.seq,
                order: change.order,
                units: change.quantity,
                currency: change.currency,
            })
            .collect(),
    })
}
