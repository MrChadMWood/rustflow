//! The bounded merge and original-receipt endpoint share a SQLite commit,
//! not a connection or an API. Neither side provisions a database.
use super::{Binding, CONFIG, UNCONFIRMED};
use flow_model::{Error, identity::blob_digest, native_consumption::ConsumptionConfirmation};
use flow_runtime::operator_recovery::unix_inbox::trusted_parents;
use rusqlite::{Connection, OpenFlags, OptionalExtension, TransactionBehavior, params};
use std::{fs, os::unix::fs::MetadataExt, path::Path, time::Duration};

pub(super) const ADAPTER: &str = "rustflow/private-orders-merge/v1";
const READ_RECEIPT: &str = "SELECT confirmation FROM receipts WHERE operation = ?1";
const READ_IDENTITY: &str = "SELECT identity FROM merge_binding WHERE singleton = 1";

pub(super) struct Writer(Connection);
pub(super) struct OriginalReader(Connection);

fn open(path: &Path, binding: &Binding, flags: OpenFlags) -> Result<Connection, Error> {
    // The receipt account may traverse and read through a provisioned group,
    // but cannot replace the DB or write the DB or rollback journal.
    let owner = binding.roles.operator_uid;
    trusted_parents(path, owner).map_err(|_| CONFIG)?;
    let parent = fs::symlink_metadata(path.parent().ok_or(CONFIG)?).map_err(|_| CONFIG)?;
    let db = fs::symlink_metadata(path).map_err(|_| CONFIG)?;
    if parent.uid() != owner
        || parent.mode() & 0o7777 != 0o2750
        || db.uid() != owner
        || !db.is_file()
        || db.gid() != parent.gid()
        || db.mode() & 0o7777 != 0o640
    {
        return Err(CONFIG);
    }
    let conn = Connection::open_with_flags(path, flags | OpenFlags::SQLITE_OPEN_NOFOLLOW)
        .map_err(|_| CONFIG)?;
    conn.busy_timeout(Duration::from_secs(1))
        .map_err(|_| CONFIG)?;
    // Merely having a `receipts` table is not a destination identity. In
    // particular, an inbox is never selectable as a merge destination.
    let mode: String = conn
        .pragma_query_value(None, "journal_mode", |row| row.get(0))
        .map_err(|_| CONFIG)?;
    let identity: String = conn
        .query_row(READ_IDENTITY, [], |row| row.get(0))
        .map_err(|_| CONFIG)?;
    if mode != "delete" || identity != binding.identity {
        return Err(CONFIG);
    }
    conn.prepare(READ_RECEIPT).map_err(|_| CONFIG)?;
    Ok(conn)
}

impl Writer {
    pub(super) fn open(path: &Path, binding: &Binding) -> Result<Self, Error> {
        let conn = open(path, binding, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
        conn.pragma_update(None, "synchronous", "FULL")
            .map_err(|_| CONFIG)?;
        Ok(Self(conn))
    }

    pub(super) fn apply(&mut self, binding: &Binding, payload: &[u8]) -> Result<(), Error> {
        self.commit(binding, payload).map_err(|_| UNCONFIRMED)
    }

    fn commit(&mut self, binding: &Binding, payload: &[u8]) -> rusqlite::Result<()> {
        let tx = self
            .0
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let identity: String = tx.query_row(READ_IDENTITY, [], |r| r.get(0))?;
        if identity != binding.identity {
            return Err(rusqlite::Error::InvalidQuery);
        }
        let operation = binding.intent.operation();
        // A retained operation is never re-evaluated against current target
        // rows, including when the previous apply changed zero rows.
        if tx
            .query_row(READ_RECEIPT, [operation], |_| Ok(()))
            .optional()?
            .is_some()
        {
            return Ok(());
        }
        let changed = tx.execute(
            "INSERT INTO orders VALUES (1, ?1)
             ON CONFLICT(id) DO UPDATE SET body = excluded.body
             WHERE orders.body IS NOT excluded.body",
            [payload],
        )?;
        let saved =
            confirmation(binding, changed as u64).map_err(|_| rusqlite::Error::InvalidQuery)?;
        tx.execute(
            "INSERT INTO receipts VALUES (?1, ?2)",
            params![operation, saved.canonical_json()],
        )?;
        tx.commit()
    }
}

impl OriginalReader {
    pub(super) fn open(path: &Path, binding: &Binding) -> Result<Self, Error> {
        let conn = open(path, binding, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        Ok(Self(conn))
    }

    pub(super) fn read(&self, binding: &Binding) -> Result<ConsumptionConfirmation, Error> {
        // Bound the read even if a provisioned DB has a bad receipt.
        let raw: String = self
            .0
            .query_row(
                "SELECT confirmation FROM receipts WHERE operation = ?1
                 AND length(CAST(confirmation AS BLOB)) <= ?2
                 AND (SELECT identity FROM merge_binding WHERE singleton = 1) = ?3",
                params![
                    binding.intent.operation(),
                    super::endpoint::MAX_RECEIPT as i64,
                    binding.identity
                ],
                |row| row.get(0),
            )
            .map_err(|_| UNCONFIRMED)?;
        parse_confirmation(binding, &raw)
    }
}

fn confirmation(binding: &Binding, count: u64) -> Result<ConsumptionConfirmation, Error> {
    let digest =
        blob_digest(format!("{ADAPTER}\0{}\0{count}", binding.intent.canonical_json()).as_bytes());
    ConsumptionConfirmation::for_intent(&binding.intent, &digest, count)
}

pub(super) fn parse_confirmation(
    binding: &Binding,
    raw: &str,
) -> Result<ConsumptionConfirmation, Error> {
    let saved = ConsumptionConfirmation::parse_retained(raw, &binding.deployment.namespace)
        .map_err(|_| UNCONFIRMED)?;
    if saved.changed_rows() > 1 || saved != confirmation(binding, saved.changed_rows())? {
        return Err(UNCONFIRMED);
    }
    Ok(saved)
}
