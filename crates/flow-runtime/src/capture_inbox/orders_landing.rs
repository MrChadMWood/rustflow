//! Exact reader and fixed normalization for an already verified stock landing.

use crate::orders_snapshot::{Change, V1, V2, schema};
use flow_model::identity::blob_digest;
use flow_store::destination_inbox::orders::{Batch, Order, ReaderPins};
use serde::Serialize;

/// Exact compiled reader pin for each historical stock source schema.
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
    Some(Batch {
        pins: pins.clone(),
        rows: decode(bytes, name)?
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

fn decode(bytes: &[u8], reader: &str) -> Option<Vec<Change>> {
    let changes: Vec<Change> = serde_json::from_slice(bytes).ok()?;
    if changes.is_empty()
        || serde_json::to_vec(&changes).ok()? != bytes
        || changes[0].seq == 0
        || changes.windows(2).any(|pair| pair[0].seq >= pair[1].seq)
        || (reader == "orders-v1" && changes.iter().any(|change| change.currency.is_some()))
    {
        return None;
    }
    Some(changes)
}

#[derive(Serialize)]
pub struct OrdersLandingSchema {
    encoding: &'static str,
    fields: Vec<LandingField>,
    digest: String,
}

#[derive(Serialize)]
struct LandingField {
    name: &'static str,
    #[serde(rename = "type")]
    kind: &'static str,
    present_in_all_rows: bool,
}

/// Observe the shape of a nonempty stock landing. The caller must verify the
/// exact artifact bytes before decoding. The source schema selects validation
/// only; it is not part of the landing shape or its digest.
pub fn observe_orders_landing_schema(
    bytes: &[u8],
    source_schema: &str,
) -> Option<OrdersLandingSchema> {
    const ENCODING: &str = "rustflow/stock-orders-json-row-shape/v1";
    let (reader, _) = orders_inbox_reader(source_schema)?;
    let changes = decode(bytes, reader)?;
    // Canonical stock JSON has three fixed fields and omits absent currency.
    // JSON integers carry no source integer width.
    let currency_count = changes.iter().filter(|row| row.currency.is_some()).count();
    let mut fields = Vec::new();
    if currency_count != 0 {
        fields.push(LandingField {
            name: "currency",
            kind: "string",
            present_in_all_rows: currency_count == changes.len(),
        });
    }
    fields.extend(
        [
            ("order", "string"),
            ("quantity", "integer"),
            ("seq", "integer"),
        ]
        .map(|(name, kind)| LandingField {
            name,
            kind,
            present_in_all_rows: true,
        }),
    );
    let digest = blob_digest(&serde_json::to_vec(&(ENCODING, &fields)).ok()?);
    Some(OrdersLandingSchema {
        encoding: ENCODING,
        fields,
        digest,
    })
}
