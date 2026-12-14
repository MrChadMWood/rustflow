//! Local key/value apply adapter. Destination changes and the exact original
//! operation receipt commit together, outside the native coordinator.
use crate::operator_recovery::unix_inbox::trusted_parents;
use flow_model::{
    Error,
    identity::blob_digest,
    native_consumption::{ConsumptionConfirmation, ProtectedConsumptionIntent},
    native_task::valid_key,
};
use rusqlite::{Connection, OpenFlags, OptionalExtension, TransactionBehavior, params};
use serde::Deserialize;
use std::{
    fs::{self, File, OpenOptions},
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::Path,
    time::Duration,
};

const TARGET: Error = Error("DAILY_BACKFILL_DESTINATION_UNCONFIRMED");
const INVALID_ROWS: Error = Error("INVALID_DAILY_BACKFILL_ROWS");

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Row {
    key: String,
    value: i64,
}

/// One immutable day of key updates with no duplicate business keys.
pub fn rows(bytes: &[u8]) -> Result<Vec<Row>, Error> {
    let mut rows: Vec<Row> = serde_json::from_slice(bytes).map_err(|_| INVALID_ROWS)?;
    if rows.iter().any(|row| !valid_key(&row.key)) {
        return Err(INVALID_ROWS);
    }
    rows.sort_unstable_by(|left, right| left.key.cmp(&right.key));
    if rows.windows(2).any(|pair| pair[0].key == pair[1].key) {
        return Err(INVALID_ROWS);
    }
    Ok(rows)
}

pub struct LocalTarget {
    conn: Connection,
    identity: String,
}

impl LocalTarget {
    /// Create a fresh target. The inode and an independent nonce jointly
    /// pin the physical destination; replacing it with a copy is refused.
    pub fn initialize(path: &Path, uid: u32) -> Result<String, Error> {
        trusted_parents(path, uid).map_err(|_| TARGET)?;
        let file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .open(path)
            .map_err(|_| TARGET)?;
        let mut conn = connect(path, true)?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| TARGET)?;
        tx.execute_batch(
            "CREATE TABLE target_binding(
                singleton INTEGER PRIMARY KEY CHECK(singleton=1), nonce TEXT NOT NULL, scope TEXT
             ) STRICT;
             INSERT INTO target_binding VALUES (1, lower(hex(randomblob(16))), NULL);
             CREATE TABLE target_rows(key TEXT PRIMARY KEY, value INTEGER NOT NULL) STRICT, WITHOUT ROWID;
             CREATE TABLE target_receipt(
                operation TEXT PRIMARY KEY, day INTEGER NOT NULL UNIQUE, confirmation TEXT NOT NULL
             ) STRICT, WITHOUT ROWID;",
        ).map_err(|_| TARGET)?;
        tx.commit().map_err(|_| TARGET)?;
        file.sync_all().map_err(|_| TARGET)?;
        File::open(path.parent().ok_or(TARGET)?)
            .and_then(|directory| directory.sync_all())
            .map_err(|_| TARGET)?;
        identity(&conn, path, uid)
    }

    pub fn open(
        path: &Path,
        uid: u32,
        expected_identity: &str,
        write: bool,
    ) -> Result<Self, Error> {
        metadata(path, uid)?;
        let conn = connect(path, write)?;
        let identity = identity(&conn, path, uid)?;
        if identity != expected_identity {
            return Err(TARGET);
        }
        Ok(Self { conn, identity })
    }

    pub fn bind_scope(&mut self, scope: &str) -> Result<(), Error> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| TARGET)?;
        let changed = tx.execute(
            "UPDATE target_binding SET scope = ?1 WHERE singleton = 1 AND (scope = ?1 OR scope IS NULL)",
            [scope],
        ).map_err(|_| TARGET)?;
        if changed != 1 {
            return Err(TARGET);
        }
        tx.commit().map_err(|_| TARGET)
    }

    pub fn read_original(
        &self,
        day: i64,
        intent: &ProtectedConsumptionIntent,
    ) -> Result<Option<ConsumptionConfirmation>, Error> {
        require_scope(&self.conn, intent)?;
        read_original(&self.conn, &self.identity, day, intent)
    }

    /// A trusted native caller must already have won the dispatch gate.
    /// No public command exposes a destination mutation without that gate.
    pub fn apply(
        &mut self,
        day: i64,
        intent: &ProtectedConsumptionIntent,
        rows: &[Row],
    ) -> Result<ConsumptionConfirmation, Error> {
        if rows.is_empty() {
            return Err(INVALID_ROWS);
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| TARGET)?;
        require_scope(&tx, intent)?;
        if let Some(original) = read_original(&tx, &self.identity, day, intent)? {
            return Ok(original);
        }
        let later: bool = tx
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM target_receipt WHERE day >= ?1)",
                [day],
                |row| row.get(0),
            )
            .map_err(|_| TARGET)?;
        if later {
            return Err(TARGET);
        }
        let mut changed_rows = 0_u64;
        {
            let mut update = tx
                .prepare(
                    "INSERT INTO target_rows VALUES (?1,?2) ON CONFLICT(key) DO UPDATE
                 SET value = excluded.value WHERE target_rows.value <> excluded.value",
                )
                .map_err(|_| TARGET)?;
            for row in rows {
                changed_rows = changed_rows
                    .checked_add(
                        update
                            .execute(params![row.key, row.value])
                            .map_err(|_| TARGET)? as u64,
                    )
                    .ok_or(TARGET)?;
            }
        }
        let confirmation = make_confirmation(&self.identity, day, intent, changed_rows)?;
        tx.execute(
            "INSERT INTO target_receipt VALUES (?1,?2,?3)",
            params![intent.operation(), day, confirmation.canonical_json()],
        )
        .map_err(|_| TARGET)?;
        tx.commit().map_err(|_| TARGET)?;
        Ok(confirmation)
    }
}

fn connect(path: &Path, write: bool) -> Result<Connection, Error> {
    let access = if write {
        OpenFlags::SQLITE_OPEN_READ_WRITE
    } else {
        OpenFlags::SQLITE_OPEN_READ_ONLY
    };
    let conn = Connection::open_with_flags(path, access | OpenFlags::SQLITE_OPEN_NOFOLLOW)
        .map_err(|_| TARGET)?;
    conn.busy_timeout(Duration::from_secs(5))
        .map_err(|_| TARGET)?;
    if write {
        conn.pragma_update(None, "synchronous", "FULL")
            .map_err(|_| TARGET)?;
    }
    Ok(conn)
}

fn metadata(path: &Path, uid: u32) -> Result<fs::Metadata, Error> {
    trusted_parents(path, uid).map_err(|_| TARGET)?;
    let parent = fs::symlink_metadata(path.parent().ok_or(TARGET)?).map_err(|_| TARGET)?;
    let meta = fs::symlink_metadata(path).map_err(|_| TARGET)?;
    if !parent.is_dir()
        || parent.uid() != uid
        || parent.mode() & 0o077 != 0
        || !meta.is_file()
        || meta.uid() != uid
        || meta.mode() & 0o077 != 0
    {
        return Err(TARGET);
    }
    Ok(meta)
}

fn identity(conn: &Connection, path: &Path, uid: u32) -> Result<String, Error> {
    let meta = metadata(path, uid)?;
    let nonce: String = conn
        .query_row(
            "SELECT nonce FROM target_binding WHERE singleton=1",
            [],
            |row| row.get(0),
        )
        .map_err(|_| TARGET)?;
    Ok(blob_digest(
        format!(
            "rustflow/key-value-target/v1\0{}\0{}\0{nonce}",
            meta.dev(),
            meta.ino()
        )
        .as_bytes(),
    ))
}

fn require_scope(conn: &Connection, intent: &ProtectedConsumptionIntent) -> Result<(), Error> {
    let scope: Option<String> = conn
        .query_row(
            "SELECT scope FROM target_binding WHERE singleton=1",
            [],
            |row| row.get(0),
        )
        .map_err(|_| TARGET)?;
    if scope.as_deref() != Some(&intent.scope_digest()) {
        return Err(TARGET);
    }
    Ok(())
}

fn read_original(
    conn: &Connection,
    identity: &str,
    day: i64,
    intent: &ProtectedConsumptionIntent,
) -> Result<Option<ConsumptionConfirmation>, Error> {
    let stored: Option<(i64, String)> = conn
        .query_row(
            "SELECT day, confirmation FROM target_receipt WHERE operation = ?1",
            [intent.operation()],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()
        .map_err(|_| TARGET)?;
    stored
        .map(|(retained_day, raw)| {
            let confirmation =
                ConsumptionConfirmation::parse_retained(&raw, intent.scope().namespace())?;
            if retained_day != day
                || confirmation
                    != make_confirmation(identity, day, intent, confirmation.changed_rows())?
            {
                return Err(TARGET);
            }
            Ok(confirmation)
        })
        .transpose()
}

fn make_confirmation(
    identity: &str,
    day: i64,
    intent: &ProtectedConsumptionIntent,
    changed_rows: u64,
) -> Result<ConsumptionConfirmation, Error> {
    let digest = blob_digest(
        format!(
            "rustflow/key-value-apply-receipt/v1\0{identity}\0{day}\0{}\0{}\0{changed_rows}",
            intent.operation(),
            intent.selection_digest()
        )
        .as_bytes(),
    );
    ConsumptionConfirmation::for_intent(intent, &digest, changed_rows)
}
