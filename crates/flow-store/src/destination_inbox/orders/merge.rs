//! Fixed singleton business row and its original, transactionally observed effect.

use super::*;
use crate::destination_inbox::{DELIVERY_SCHEMA, TERMINAL_SCHEMA};
use serde::Deserialize;

pub const ORDERS_SCHEMA: &str =
    "CREATE TABLE orders (id INTEGER PRIMARY KEY, body BLOB NOT NULL) STRICT";
pub(in crate::destination_inbox) const FORMAT: i32 = 4;
const RECEIPT_SCHEMA: &str = "CREATE TABLE inbox_order_merge (
        operation TEXT PRIMARY KEY REFERENCES inbox_terminal(operation),
        source_schema TEXT NOT NULL,
        reader TEXT NOT NULL,
        target_schema TEXT NOT NULL,
        before_body BLOB,
        after_body BLOB NOT NULL,
        target_version TEXT NOT NULL,
        changed_rows INTEGER NOT NULL CHECK (changed_rows BETWEEN 0 AND 1)
    ) STRICT, WITHOUT ROWID";
const BODY_LIMIT: usize = flow_model::native_task::STOCK_ORDERS_SNAPSHOT_LIMIT as usize;

/// The same fixed conditional upsert used by the private orders operator.
/// The caller owns the effect transaction, receipt and dispatch authority.
pub fn conditional_upsert(
    tx: &rusqlite::Transaction<'_>,
    payload: &[u8],
) -> rusqlite::Result<usize> {
    tx.execute(
        "INSERT INTO orders VALUES (1, ?1)
         ON CONFLICT(id) DO UPDATE SET body = excluded.body
         WHERE orders.body IS NOT excluded.body",
        [payload],
    )
}

pub fn target_schema() -> String {
    blob_digest(ORDERS_SCHEMA.as_bytes())
}

pub(in crate::destination_inbox) fn initialize(tx: &Connection) -> Result<()> {
    tx.execute_batch(ORDERS_SCHEMA)?;
    tx.execute_batch(RECEIPT_SCHEMA)?;
    observe_schema(tx)?;
    Ok(())
}

pub(in crate::destination_inbox) fn observe_schema(conn: &Connection) -> Result<String> {
    let ddl: String = conn.query_row(
        "SELECT sql FROM main.sqlite_schema WHERE type = 'table' AND name = 'orders'",
        [],
        |row| row.get(0),
    )?;
    if ddl != ORDERS_SCHEMA {
        return Err(InboxError::BindingMismatch);
    }
    Ok(blob_digest(ddl.as_bytes()))
}

fn check_write_schema(tx: &rusqlite::Transaction<'_>) -> Result<()> {
    // Run under the same IMMEDIATE transaction as all four writes, using
    // only the provisioned insert-only receipt constraints.
    for (table, ddl) in [
        ("inbox_terminal", TERMINAL_SCHEMA),
        ("inbox_order_merge", RECEIPT_SCHEMA),
        ("inbox_delivery", DELIVERY_SCHEMA),
    ] {
        if !tx.query_row(
            "SELECT EXISTS (SELECT 1 FROM main.sqlite_schema
              WHERE type = 'table' AND name = ?1 AND sql = ?2)",
            params![table, ddl],
            |row| row.get::<_, bool>(0),
        )? {
            return Err(InboxError::BindingMismatch);
        }
    }
    // Explicit indexes can add a foreign-key parent key on the mutable
    // business body. Keep SQLite's own indexes and constraints in force.
    let additional_effects: bool = tx.query_row(
        "SELECT EXISTS (SELECT 1 FROM main.sqlite_schema
         WHERE tbl_name COLLATE NOCASE IN ('orders', 'inbox_terminal', 'inbox_order_merge', 'inbox_delivery')
           AND (type = 'trigger' OR (type = 'index' AND sql IS NOT NULL)))",
        [],
        |row| row.get(0),
    )?;
    if additional_effects {
        return Err(InboxError::BindingMismatch);
    }
    Ok(())
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct BusinessOrder {
    order_id: String,
    units: u32,
    currency: Option<String>,
}

fn payload(batch: &Batch) -> Result<Vec<u8>> {
    let [order] = batch.rows.as_slice() else {
        return Err(InboxError::InvalidIntent);
    };
    if order.sequence == 0
        || !valid_digest(&batch.pins.source_schema)
        || !valid_digest(&batch.pins.reader)
    {
        return Err(InboxError::InvalidIntent);
    }
    let row = BusinessOrder {
        order_id: order.order.clone(),
        units: order.units,
        currency: order.currency.clone(),
    };
    serde_json::to_vec(&row).map_err(|_| InboxError::InvalidIntent)
}

fn parse_body(bytes: &[u8]) -> Result<BusinessOrder> {
    if bytes.len() > BODY_LIMIT {
        return Err(InboxError::InconsistentTerminal);
    }
    let row = serde_json::from_slice(bytes).map_err(|_| InboxError::InconsistentTerminal)?;
    if serde_json::to_vec(&row).map_err(|_| InboxError::InconsistentTerminal)? != bytes {
        return Err(InboxError::InconsistentTerminal);
    }
    Ok(row)
}

fn current_body(tx: &Connection) -> Result<Option<Vec<u8>>> {
    if tx.query_row(
        "SELECT EXISTS (SELECT 1 FROM orders WHERE id <> 1 OR length(body) > ?1)",
        [BODY_LIMIT as i64],
        |row| row.get::<_, bool>(0),
    )? {
        return Err(InboxError::BindingMismatch);
    }
    Ok(tx
        .query_row("SELECT body FROM orders WHERE id = 1", [], |row| row.get(0))
        .optional()?)
}

pub(in crate::destination_inbox) struct Effect {
    schema: String,
    before: Option<Vec<u8>>,
    after: Vec<u8>,
    target_version: String,
    version: String,
    count: u64,
}

/// Digests from one historical merge receipt, excluding any business payload.
#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct TargetObservation {
    pub target_schema: String,
    pub target_version: String,
}

impl Effect {
    fn observed(
        operation: &str,
        pins: &ReaderPins,
        schema: String,
        before: Option<Vec<u8>>,
        after: Vec<u8>,
        count: u64,
    ) -> Result<Self> {
        let order = parse_body(&after)?;
        if let Some(before) = &before
            && parse_body(before)?.order_id != order.order_id
        {
            return Err(InboxError::BindingMismatch);
        }
        if count != u64::from(before.as_deref() != Some(after.as_slice())) {
            return Err(InboxError::InconsistentTerminal);
        }
        let prior_version = before.as_deref().map(blob_digest);
        let target_version = blob_digest(&after);
        let version = blob_digest(
            &serde_json::to_vec(&(
                "rustflow/inbox-orders-merge-effect/v1",
                operation,
                &pins.source_schema,
                &pins.reader,
                &schema,
                prior_version,
                &target_version,
                count,
            ))
            .map_err(|_| InboxError::InvalidIntent)?,
        );
        Ok(Self {
            schema,
            before,
            after,
            target_version,
            version,
            count,
        })
    }

    pub(in crate::destination_inbox) fn apply(
        tx: &rusqlite::Transaction<'_>,
        operation: &str,
        batch: &Batch,
    ) -> Result<Self> {
        check_write_schema(tx)?;
        let schema = observe_schema(tx)?;
        let before = current_body(tx)?;
        let intended = payload(batch)?;
        let row = parse_body(&intended)?;
        if let Some(before) = &before
            && parse_body(before)?.order_id != row.order_id
        {
            return Err(InboxError::BindingMismatch);
        }
        let count = conditional_upsert(tx, &intended)? as u64;
        let actual = current_body(tx)?.ok_or(InboxError::InconsistentTerminal)?;
        if actual != intended {
            return Err(InboxError::InconsistentTerminal);
        }
        Self::observed(operation, &batch.pins, schema, before, actual, count)
    }

    pub(in crate::destination_inbox) fn proof(&self) -> (&str, u64) {
        (&self.version, self.count)
    }

    pub(in crate::destination_inbox) fn into_observation(self) -> TargetObservation {
        TargetObservation {
            target_schema: self.schema,
            target_version: self.target_version,
        }
    }

    pub(in crate::destination_inbox) fn insert(
        &self,
        tx: &Connection,
        operation: &str,
        pins: &ReaderPins,
    ) -> Result<()> {
        tx.execute(
            "INSERT INTO inbox_order_merge VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
            params![
                operation,
                pins.source_schema,
                pins.reader,
                self.schema,
                self.before,
                self.after,
                self.target_version,
                self.count as i64
            ],
        )?;
        Ok(())
    }
}

pub(in crate::destination_inbox) fn verified_effect(
    conn: &Connection,
    operation: &str,
    pins: &ReaderPins,
) -> Result<Effect> {
    observe_schema(conn)?;
    retained_effect(conn, operation, pins)
}

/// Read the observation made by the original effect transaction. The current
/// orders table and its DDL are outside this historical evidence boundary.
pub(in crate::destination_inbox) fn retained_effect(
    conn: &Connection,
    operation: &str,
    pins: &ReaderPins,
) -> Result<Effect> {
    let (schema, before, after, target_version, count) = conn.query_row(
            "SELECT target_schema, before_body, after_body, target_version, changed_rows FROM inbox_order_merge
         WHERE operation = ?1 AND source_schema = ?2 AND reader = ?3 AND target_schema = ?4
         AND (before_body IS NULL OR length(before_body) <= ?5) AND length(after_body) <= ?5
         AND length(CAST(target_version AS BLOB)) = 71",
            params![
                operation,
                pins.source_schema,
                pins.reader,
                target_schema(),
                BODY_LIMIT as i64
            ],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get::<_, String>(3)?, row.get::<_, i64>(4)?)),
        )?;
    let count = u64::try_from(count).map_err(|_| InboxError::InconsistentTerminal)?;
    let effect = Effect::observed(operation, pins, schema, before, after, count)?;
    if effect.target_version != target_version {
        return Err(InboxError::InconsistentTerminal);
    }
    Ok(effect)
}

pub(in crate::destination_inbox) fn matches_submission(
    conn: &Connection,
    operation: &str,
    batch: &Batch,
) -> Result<bool> {
    Ok(verified_effect(conn, operation, &batch.pins)?.after == payload(batch)?)
}
