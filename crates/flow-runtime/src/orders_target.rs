//! Historical evidence for the private, owner-provisioned orders sensor.
//! The read path never queries current orders. Its authority is the exact
//! destination receipt digest already accepted by the native consumer.
use crate::operator_recovery::unix_inbox::trusted_parents;
use flow_model::{
    Error, identity::blob_digest, native_consumption::ConsumptionConfirmation,
    native_task::valid_digest,
};
use rusqlite::{Connection, OpenFlags};
use serde::{Deserialize, Serialize};
use std::{fs, os::unix::fs::MetadataExt, path::Path, time::Duration};

const INVALID: Error = Error("INVALID_ORDERS_TARGET_OBSERVATION");
const BODY_LIMIT: usize = 1024 * 1024;
pub const ORDERED_PAIR: u32 = 0x52464d50; // RFMP
pub const DECLARATION_FORMAT: u32 = 1; // SQLite user_version
pub const ORDERS_SCHEMA: &str =
    "CREATE TABLE orders (id INTEGER PRIMARY KEY, body BLOB NOT NULL) STRICT";

/// A content version of the observed orders table (one row), not a version
/// of the entire destination database or a transform declaration.
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Observation {
    pub identity: String,
    pub schema: String,
    pub version: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub declaration_digest: Option<String>,
}

impl Observation {
    pub fn from_row(identity: String, ddl: &str, body: &[u8]) -> Result<Self, Error> {
        if ddl != ORDERS_SCHEMA || body.len() > BODY_LIMIT || !valid_digest(&identity) {
            return Err(INVALID);
        }
        let schema = blob_digest(ddl.as_bytes());
        let version = digest(&(
            "rustflow/orders-target-row/v1",
            &schema,
            1,
            blob_digest(body),
        ))?;
        Ok(Self {
            identity,
            schema,
            version,
            declaration_digest: None,
        })
    }

    pub fn receipt_digest(
        &self,
        definition: &str,
        operation: &str,
        selection: &str,
        changed_rows: u64,
    ) -> Result<String, Error> {
        if changed_rows > 1
            || !valid_digest(&self.identity)
            || self.schema != blob_digest(ORDERS_SCHEMA.as_bytes())
            || !valid_digest(&self.version)
        {
            return Err(INVALID);
        }
        let subject = (
            definition,
            operation,
            selection,
            changed_rows,
            &self.identity,
            &self.schema,
            &self.version,
        );
        match &self.declaration_digest {
            Some(pin) if valid_digest(pin) => {
                digest(&("rustflow/orders-target-receipt/v2", subject, pin))
            }
            Some(_) => Err(INVALID),
            None => digest(&(
                "rustflow/orders-target-receipt/v1",
                definition,
                operation,
                selection,
                changed_rows,
                &self.identity,
                &self.schema,
                &self.version,
            )),
        }
    }

    pub fn matches(&self, definition: &str, confirmation: &ConsumptionConfirmation) -> bool {
        self.receipt_digest(
            definition,
            confirmation.operation(),
            confirmation.selection_digest(),
            confirmation.changed_rows(),
        )
        .is_ok_and(|digest| digest == confirmation.receipt_digest())
    }
}

fn digest(value: &impl Serialize) -> Result<String, Error> {
    Ok(blob_digest(
        &serde_json::to_vec(value).map_err(|_| INVALID)?,
    ))
}

/// Read the retained observation and the exact receipt in one SQLite query.
/// The caller must still verify the receipt and the observation commitment.
pub fn read_retained(
    conn: &Connection,
    definition: &str,
    operation: &str,
) -> Result<(String, Observation), Error> {
    let tx = conn.unchecked_transaction().map_err(|_| INVALID)?;
    let format: u32 = tx
        .pragma_query_value(None, "user_version", |r| r.get(0))
        .map_err(|_| INVALID)?;
    let declaration = match format {
        0 => "NULL",
        DECLARATION_FORMAT => {
            "CASE WHEN length(CAST(h.declaration AS BLOB)) = 71 THEN h.declaration
                                    WHEN h.declaration IS NOT NULL THEN '' END"
        }
        _ => return Err(INVALID),
    };
    let (receipt, identity, ddl, body, pin): (String, String, String, Vec<u8>, Option<String>) = tx
        .query_row(
            &format!(
                "SELECT r.confirmation, h.target, h.ddl, h.body, {declaration}
             FROM receipts r JOIN initial_orders_observation h ON h.operation = r.operation
             WHERE r.operation = ?1
               AND (SELECT identity FROM merge_binding WHERE singleton = 1) = ?2
               AND length(CAST(r.confirmation AS BLOB)) <= 4096
               AND length(CAST(h.target AS BLOB)) = 71
               AND h.ddl = ?3 AND length(h.body) <= ?4"
            ),
            (operation, definition, ORDERS_SCHEMA, BODY_LIMIT as i64),
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
        )
        .map_err(|_| INVALID)?;
    let mut observation = Observation::from_row(identity, &ddl, &body)?;
    observation.declaration_digest = pin;
    Ok((receipt, observation))
}

/// A private locator supplies bytes only. An exact receipt and its commitment
/// must match the joined native read before anything is projected.
pub fn verify(
    path: &Path,
    uid: u32,
    definition: &str,
    confirmation: &ConsumptionConfirmation,
) -> Result<Observation, Error> {
    trusted_parents(path, uid).map_err(|_| INVALID)?;
    let metadata = fs::symlink_metadata(path).map_err(|_| INVALID)?;
    if !metadata.is_file() || metadata.uid() != uid || metadata.mode() & 0o7777 != 0o640 {
        return Err(INVALID);
    }
    let conn = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NOFOLLOW,
    )
    .map_err(|_| INVALID)?;
    conn.busy_timeout(Duration::from_secs(1))
        .map_err(|_| INVALID)?;
    conn.pragma_update(None, "trusted_schema", false)
        .map_err(|_| INVALID)?;
    let app: u32 = conn
        .pragma_query_value(None, "application_id", |r| r.get(0))
        .map_err(|_| INVALID)?;
    let mode: String = conn
        .pragma_query_value(None, "journal_mode", |r| r.get(0))
        .map_err(|_| INVALID)?;
    if app != ORDERED_PAIR || mode != "delete" {
        return Err(INVALID);
    }
    let (raw, observation) = read_retained(&conn, definition, confirmation.operation())?;
    if raw != confirmation.canonical_json() || !observation.matches(definition, confirmation) {
        return Err(INVALID);
    }
    Ok(observation)
}
