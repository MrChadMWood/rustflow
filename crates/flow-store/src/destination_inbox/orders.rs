//! Fixed normalized orders relation in the local protected inbox.

use super::*;
use serde::Serialize;

pub mod merge;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Target {
    Audit,
    Merge,
}

#[derive(Clone, Copy)]
pub struct Selection<'a> {
    pub target: Target,
    pub pins: &'a ReaderPins,
}

pub(super) const FORMAT: i32 = 3;
pub(super) const SCHEMA: &str = "
    CREATE TABLE inbox_order_effect (
        operation TEXT PRIMARY KEY REFERENCES inbox_terminal(operation),
        source_schema TEXT NOT NULL,
        reader TEXT NOT NULL,
        target_schema TEXT NOT NULL,
        effect_version TEXT NOT NULL
    ) STRICT, WITHOUT ROWID;
    CREATE TABLE inbox_orders (
        operation TEXT NOT NULL REFERENCES inbox_order_effect(operation),
        ordinal INTEGER NOT NULL,
        source_sequence TEXT NOT NULL,
        order_id TEXT NOT NULL,
        units INTEGER NOT NULL CHECK (units BETWEEN 0 AND 4294967295),
        currency TEXT,
        PRIMARY KEY (operation, ordinal)
    ) STRICT, WITHOUT ROWID;
";

const COLUMNS: [(&str, &str, bool, i64); 6] = [
    ("operation", "TEXT", true, 1),
    ("ordinal", "INTEGER", true, 2),
    ("source_sequence", "TEXT", true, 0),
    ("order_id", "TEXT", true, 0),
    ("units", "INTEGER", true, 0),
    ("currency", "TEXT", false, 0),
];
const MAX_ROWS: usize = 128;

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Order {
    pub sequence: u64,
    pub order: String,
    pub units: u32,
    pub currency: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReaderPins {
    pub source_schema: String,
    pub reader: String,
}

pub struct Batch {
    pub pins: ReaderPins,
    pub rows: Vec<Order>,
}

pub(super) enum Effect<'a> {
    Audit {
        batch: &'a Batch,
        schema: String,
        version: String,
    },
    Merge(merge::Effect),
}

impl<'a> Effect<'a> {
    pub(super) fn apply(
        tx: &rusqlite::Transaction<'_>,
        operation: &str,
        target: Target,
        batch: &'a Batch,
    ) -> Result<Self> {
        match target {
            Target::Audit => {
                let schema = observe_schema(tx)?;
                let version = batch.version(operation, &schema)?;
                Ok(Self::Audit {
                    batch,
                    schema,
                    version,
                })
            }
            Target::Merge => Ok(Self::Merge(merge::Effect::apply(tx, operation, batch)?)),
        }
    }

    pub(super) fn proof(&self) -> (&str, u64) {
        match self {
            Self::Audit { batch, version, .. } => (version, batch.rows.len() as u64),
            Self::Merge(effect) => effect.proof(),
        }
    }

    pub(super) fn insert(&self, tx: &Connection, operation: &str, pins: &ReaderPins) -> Result<()> {
        match self {
            Self::Audit {
                batch,
                schema,
                version,
            } => batch.insert(tx, operation, schema, version),
            Self::Merge(effect) => effect.insert(tx, operation, pins),
        }
    }
}

/// Contract pin for the fixed target. The observed digest is computed from
/// SQLite's actual column metadata in the destination transaction.
pub fn target_schema() -> String {
    schema_digest(&COLUMNS)
}

fn schema_digest(columns: &impl Serialize) -> String {
    blob_digest(&serde_json::to_vec(&("rustflow/inbox-orders-target-schema/v1", columns)).unwrap())
}

pub(super) fn observe_schema(conn: &Connection) -> Result<String> {
    let mut statement = conn.prepare(
        "SELECT name, type, \"notnull\", pk FROM pragma_table_xinfo('inbox_orders')
         WHERE hidden = 0 ORDER BY cid LIMIT 7",
    )?;
    let columns = statement
        .query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, bool>(2)?,
                row.get::<_, i64>(3)?,
            ))
        })?
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let digest = schema_digest(&columns);
    let strict = conn.query_row(
        "SELECT strict = 1 AND wr = 1 AND ncol = 6
         FROM pragma_table_list WHERE \"schema\" = 'main' AND name = 'inbox_orders' AND type = 'table'",
        [],
        |row| row.get::<_, bool>(0),
    )?;
    if digest != target_schema() || !strict {
        return Err(InboxError::BindingMismatch);
    }
    Ok(digest)
}

impl Batch {
    pub(super) fn version(&self, operation: &str, target_schema: &str) -> Result<String> {
        if !valid_digest(&self.pins.source_schema)
            || !valid_digest(&self.pins.reader)
            || !(1..=MAX_ROWS).contains(&self.rows.len())
            || self.rows[0].sequence == 0
            || self
                .rows
                .windows(2)
                .any(|pair| pair[0].sequence >= pair[1].sequence)
        {
            return Err(InboxError::InvalidIntent);
        }
        Ok(blob_digest(
            &serde_json::to_vec(&(
                "rustflow/inbox-orders-effect/v1",
                operation,
                &self.pins.source_schema,
                &self.pins.reader,
                target_schema,
                &self.rows,
            ))
            .map_err(|_| InboxError::InvalidIntent)?,
        ))
    }

    pub(super) fn insert(
        &self,
        tx: &Connection,
        operation: &str,
        target_schema: &str,
        version: &str,
    ) -> Result<()> {
        tx.execute(
            "INSERT INTO inbox_order_effect VALUES (?1, ?2, ?3, ?4, ?5)",
            params![
                operation,
                self.pins.source_schema,
                self.pins.reader,
                target_schema,
                version
            ],
        )?;
        let mut insert = tx.prepare("INSERT INTO inbox_orders VALUES (?1, ?2, ?3, ?4, ?5, ?6)")?;
        for (ordinal, order) in self.rows.iter().enumerate() {
            insert.execute(params![
                operation,
                ordinal as i64,
                order.sequence.to_string(),
                order.order,
                order.units,
                order.currency,
            ])?;
        }
        Ok(())
    }
}

pub(super) fn verified_version(
    conn: &Connection,
    operation: &str,
    expected: &ReaderPins,
) -> Result<(String, u64)> {
    let observed = observe_schema(conn)?;
    let (source_schema, reader, retained_schema, version): (String, String, String, String) = conn
        .query_row(
            "SELECT source_schema, reader, target_schema, effect_version
             FROM inbox_order_effect WHERE operation = ?1",
            [operation],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )?;
    if source_schema != expected.source_schema || reader != expected.reader {
        return Err(InboxError::BindingMismatch);
    }
    let mut statement = conn.prepare(
        "SELECT ordinal, source_sequence, order_id, units, currency
         FROM inbox_orders WHERE operation = ?1 ORDER BY ordinal LIMIT ?2",
    )?;
    let mut records = statement.query(params![operation, (MAX_ROWS + 1) as i64])?;
    let mut rows = Vec::new();
    while let Some(row) = records.next()? {
        let raw: &str = row
            .get_ref(1)?
            .as_str()
            .map_err(|_| InboxError::InconsistentTerminal)?;
        let sequence: u64 = raw.parse().map_err(|_| InboxError::InconsistentTerminal)?;
        if row.get::<_, i64>(0)? != rows.len() as i64 || raw != sequence.to_string() {
            return Err(InboxError::InconsistentTerminal);
        }
        rows.push(Order {
            sequence,
            order: row.get(2)?,
            units: row.get(3)?,
            currency: row.get(4)?,
        });
    }
    let batch = Batch {
        pins: ReaderPins {
            source_schema,
            reader,
        },
        rows,
    };
    if retained_schema != observed || batch.version(operation, &observed)? != version {
        return Err(InboxError::InconsistentTerminal);
    }
    Ok((version, batch.rows.len() as u64))
}
