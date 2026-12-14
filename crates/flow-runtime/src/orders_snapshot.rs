//! Bounded reader for content-pinned `sample-orders-v1` source snapshots.
use flow_model::{
    identity::blob_digest,
    native_task::{Checkpoint, EmptyCapture},
};
use serde::{Deserialize, Serialize};
use std::{
    fs::OpenOptions,
    io::{self, Read},
    os::unix::fs::OpenOptionsExt,
    path::Path,
};

pub use flow_model::native_task::{
    STOCK_ORDERS_EMPTY_READER as READER, STOCK_ORDERS_SNAPSHOT_LIMIT as LIMIT,
    STOCK_ORDERS_STREAM as STREAM,
};
pub const V1: [[&str; 2]; 3] = [
    ["seq", "uint64"],
    ["order", "string"],
    ["quantity", "uint32"],
];
pub const V2: [[&str; 2]; 4] = [
    ["seq", "uint64"],
    ["order", "string"],
    ["quantity", "uint32"],
    ["currency", "nullable-string"],
];

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Snapshot {
    stream: String,
    sealed_through: u64,
    columns: Vec<[String; 2]>,
    changes: Vec<Change>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Change {
    seq: u64,
    order: String,
    quantity: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    currency: Option<String>,
}

pub struct Completed {
    pub capture: EmptyCapture,
    pub rows: Option<String>,
    pub snapshot_pin: String,
    pub columns: Vec<[String; 2]>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Refusal {
    Read(io::ErrorKind),
    Unbounded,
    SnapshotSubstitution,
    UnsupportedSnapshot,
    WrongPredecessor,
}

pub fn cursor(seq: u64) -> String {
    blob_digest(format!("fixture-order-sequence-v1\0{STREAM}\0{seq}").as_bytes())
}

pub fn schema(columns: &impl Serialize) -> String {
    blob_digest(&serde_json::to_vec(&("fixture-order-columns-v1", columns)).unwrap())
}

/// Exact compiled reader pin for each historical stock landing schema.
pub fn inbox_reader(schema_pin: &str) -> Option<(&'static str, String)> {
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

pub(crate) fn normalize_inbox_landing(
    bytes: &[u8],
    schema_pin: &str,
    reader: &str,
) -> Option<flow_store::destination_inbox::orders::Batch> {
    use flow_store::destination_inbox::orders::{Batch, Order};
    let (name, expected) = inbox_reader(schema_pin)?;
    if expected != reader {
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
        source_schema: schema_pin.into(),
        reader: reader.into(),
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

pub fn window(after: u64, through: u64, snapshot_pin: &str) -> String {
    blob_digest(
        &serde_json::to_vec(&(
            "fixture-order-snapshot-range-v1",
            STREAM,
            after,
            through,
            snapshot_pin,
        ))
        .unwrap(),
    )
}

pub fn input_pin(
    identity: &impl Serialize,
    head: &Checkpoint,
    after: u64,
    through: u64,
    snapshot_pin: &str,
) -> String {
    blob_digest(
        &serde_json::to_vec(&(
            "fixture-order-poll-plan-v1",
            identity,
            STREAM,
            head.revision,
            &head.cursor,
            after,
            through,
            snapshot_pin,
        ))
        .unwrap(),
    )
}

/// Read a pinned snapshot sealed through `through` and project `(after, through]`.
/// `after` must identify the given checkpoint; an empty projection still
/// carries the observed schema, window and next cursor.
pub fn observe(
    file: &Path,
    snapshot_pin: &str,
    head: &Checkpoint,
    after: u64,
    through: u64,
) -> Result<Completed, Refusal> {
    if through <= after
        || (after == 0 && *head != Checkpoint::default())
        || (after != 0 && head.cursor.as_deref() != Some(cursor(after).as_str()))
    {
        return Err(Refusal::WrongPredecessor);
    }
    let io = |e: io::Error| Refusal::Read(e.kind());
    let fd = OpenOptions::new()
        .read(true)
        .custom_flags((rustix::fs::OFlags::NOFOLLOW | rustix::fs::OFlags::NONBLOCK).bits() as i32)
        .open(file)
        .map_err(io)?;
    if !fd.metadata().map_err(io)?.is_file() {
        return Err(Refusal::Unbounded);
    }
    let mut bytes = Vec::new();
    fd.take(LIMIT + 1).read_to_end(&mut bytes).map_err(io)?;
    if bytes.len() as u64 > LIMIT {
        return Err(Refusal::Unbounded);
    }
    if blob_digest(&bytes) != snapshot_pin {
        return Err(Refusal::SnapshotSubstitution);
    }
    let snapshot: Snapshot =
        serde_json::from_slice(&bytes).map_err(|_| Refusal::UnsupportedSnapshot)?;
    let v1 = snapshot.columns == V1;
    if snapshot.stream != STREAM
        || snapshot.sealed_through != through
        || (!v1 && snapshot.columns != V2)
        || snapshot.changes.windows(2).any(|w| w[0].seq >= w[1].seq)
        || snapshot
            .changes
            .iter()
            .any(|row| row.seq == 0 || row.seq > through || (v1 && row.currency.is_some()))
    {
        return Err(Refusal::UnsupportedSnapshot);
    }
    let rows: Vec<_> = snapshot
        .changes
        .iter()
        .filter(|row| row.seq > after)
        .collect();
    Ok(Completed {
        capture: EmptyCapture {
            source: STREAM.into(),
            expected_revision: head.revision,
            next_cursor: cursor(through),
            window: window(after, through, snapshot_pin),
            schema: schema(&snapshot.columns),
        },
        rows: (!rows.is_empty()).then(|| serde_json::to_string(&rows).unwrap()),
        snapshot_pin: snapshot_pin.into(),
        columns: snapshot.columns,
    })
}
