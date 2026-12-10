//! The bounded merge and original-receipt endpoint share a SQLite commit,
//! not a connection or an API. Only the owner route provisions a database.
use super::{Binding, CONFIG, UNCONFIRMED, target_manifest::Association};
use flow_model::{Error, identity::blob_digest, native_consumption::ConsumptionConfirmation};
use flow_runtime::{
    operator_recovery::unix_inbox::trusted_parents,
    orders_target::{self, DECLARATION_FORMAT, ORDERED_PAIR, ORDERS_SCHEMA, Observation},
};
use rusqlite::{Connection, OpenFlags, OptionalExtension, TransactionBehavior, params};
use std::{
    fs,
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::Path,
    time::Duration,
};

pub(super) const ADAPTER: &str = "rustflow/private-orders-merge/v1";
const READ_RECEIPT: &str = "SELECT confirmation FROM receipts WHERE operation = ?1";
const READ_IDENTITY: &str = "SELECT identity FROM merge_binding WHERE singleton = 1";

struct Authorized {
    conn: Connection,
    anchor: String,
    exact: String,
    ordered_pair: bool,
    initial_observation_target: Option<String>,
    initial_declaration_digest: Option<String>,
}

pub(super) struct PriorReceipt {
    pub(super) operation: String,
    pub(super) confirmation: String,
}

pub(super) struct Writer(Authorized, Option<PriorReceipt>);
pub(super) struct OriginalReader(Authorized);

pub(super) fn initialize(path: &Path, anchor: &str) -> Result<(), Error> {
    fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .map_err(|_| CONFIG)?;
    let mut conn = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NOFOLLOW,
    )
    .map_err(|_| CONFIG)?;
    conn.pragma_update(None, "synchronous", "FULL")
        .map_err(|_| CONFIG)?;
    let tx = conn.transaction().map_err(|_| CONFIG)?;
    tx.pragma_update(None, "application_id", ORDERED_PAIR)
        .map_err(|_| CONFIG)?;
    tx.pragma_update(None, "user_version", DECLARATION_FORMAT)
        .map_err(|_| CONFIG)?;
    tx.execute_batch(&format!(
        "CREATE TABLE merge_binding (singleton INTEGER PRIMARY KEY CHECK(singleton = 1), identity TEXT NOT NULL) STRICT;
         {ORDERS_SCHEMA};
         CREATE TABLE receipts (operation TEXT PRIMARY KEY, confirmation TEXT NOT NULL) STRICT;
         CREATE TABLE initial_orders_observation (
             operation TEXT PRIMARY KEY, target TEXT NOT NULL, ddl TEXT NOT NULL, body BLOB NOT NULL,
             declaration TEXT
         ) STRICT;",
    ))
    .map_err(|_| CONFIG)?;
    tx.execute("INSERT INTO merge_binding VALUES (1, ?1)", [anchor])
        .map_err(|_| CONFIG)?;
    tx.commit().map_err(|_| CONFIG)
}

fn open(
    path: &Path,
    binding: &Binding,
    association: Option<&Association>,
    flags: OpenFlags,
) -> Result<Authorized, Error> {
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
    let anchor = if let Some(association) = association {
        association.check_target(path, &db)?;
        association.anchor(binding)?
    } else {
        &binding.identity
    };
    let conn = Connection::open_with_flags(path, flags | OpenFlags::SQLITE_OPEN_NOFOLLOW)
        .map_err(|_| CONFIG)?;
    if let Some(association) = association {
        association.check_target(path, &fs::symlink_metadata(path).map_err(|_| CONFIG)?)?;
    }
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
    let app: u32 = conn
        .pragma_query_value(None, "application_id", |row| row.get(0))
        .map_err(|_| CONFIG)?;
    let ordered_pair = app == ORDERED_PAIR;
    if mode != "delete"
        || identity != anchor
        || ordered_pair != association.is_some_and(Association::is_provisioned)
    {
        return Err(CONFIG);
    }
    conn.prepare(READ_RECEIPT).map_err(|_| CONFIG)?;
    let initial_observation_target = association
        .map(|pair| pair.initial_observation_target(binding))
        .transpose()?
        .flatten();
    let initial_declaration_digest = initial_observation_target
        .as_ref()
        .and(association.and_then(Association::sensor))
        .and_then(|sensor| sensor.initial_declaration_digest.clone());
    if let Some(pin) = &initial_declaration_digest {
        let format: u32 = conn
            .pragma_query_value(None, "user_version", |row| row.get(0))
            .map_err(|_| CONFIG)?;
        if !flow_model::native_task::valid_digest(pin) || format != DECLARATION_FORMAT {
            return Err(CONFIG);
        }
    }
    Ok(Authorized {
        conn,
        anchor: anchor.into(),
        exact: binding.identity.clone(),
        ordered_pair,
        initial_observation_target,
        initial_declaration_digest,
    })
}

fn check_prior(conn: &Connection, prior: Option<&PriorReceipt>) -> rusqlite::Result<()> {
    if let Some(prior) = prior {
        let exact: bool = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM receipts
                           WHERE operation = ?1 COLLATE BINARY AND confirmation = ?2 COLLATE BINARY)",
            params![prior.operation, prior.confirmation],
            |r| r.get(0),
        )?;
        if !exact {
            return Err(rusqlite::Error::InvalidQuery);
        }
    }
    Ok(())
}

impl Writer {
    pub(super) fn check_order(&self, ordered: bool) -> Result<(), Error> {
        (!self.0.ordered_pair || ordered)
            .then_some(())
            .ok_or(CONFIG)
    }

    pub(super) fn open(
        path: &Path,
        binding: &Binding,
        association: Option<&Association>,
        prior: Option<PriorReceipt>,
    ) -> Result<Self, Error> {
        if association.and_then(|a| a.predecessor(binding)).is_some() != prior.is_some() {
            return Err(CONFIG);
        }
        let target = open(
            path,
            binding,
            association,
            OpenFlags::SQLITE_OPEN_READ_WRITE,
        )?;
        check_prior(&target.conn, prior.as_ref()).map_err(|_| CONFIG)?;
        target
            .conn
            .pragma_update(None, "synchronous", "FULL")
            .map_err(|_| CONFIG)?;
        Ok(Self(target, prior))
    }

    pub(super) fn apply(
        &mut self,
        binding: &Binding,
        payload: &[u8],
        may_start: impl FnOnce() -> bool,
    ) -> Result<(), Error> {
        self.commit(binding, payload, may_start)
            .map_err(|_| UNCONFIRMED)
    }

    fn commit(
        &mut self,
        binding: &Binding,
        payload: &[u8],
        may_start: impl FnOnce() -> bool,
    ) -> rusqlite::Result<()> {
        let tx = self
            .0
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let identity: String = tx.query_row(READ_IDENTITY, [], |r| r.get(0))?;
        if identity != self.0.anchor || binding.identity != self.0.exact {
            return Err(rusqlite::Error::InvalidQuery);
        }
        check_prior(&tx, self.1.as_ref())?;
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
        // A bounded handoff may have expired while acquiring the write lock
        // or checking the exact target. Do not start its mutation in that case.
        if !may_start() {
            return Err(rusqlite::Error::InvalidQuery);
        }
        let changed = tx.execute(
            "INSERT INTO orders VALUES (1, ?1)
             ON CONFLICT(id) DO UPDATE SET body = excluded.body
             WHERE orders.body IS NOT excluded.body",
            [payload],
        )?;
        let observation = if let Some(target) = &self.0.initial_observation_target {
            // Read back the actual bounded table in the effect transaction.
            // There is exactly one row in this adapter's observed table.
            let (ddl, body): (String, Vec<u8>) = tx.query_row(
                "SELECT s.sql, o.body FROM sqlite_schema s, orders o
                 WHERE s.type = 'table' AND s.name = 'orders' AND s.sql = ?1
                   AND o.id = 1 AND NOT EXISTS (SELECT 1 FROM orders WHERE id <> 1)
                   AND length(o.body) <= ?2",
                params![ORDERS_SCHEMA, super::INPUT_LIMIT as i64],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )?;
            let mut observation = Observation::from_row(target.clone(), &ddl, &body)
                .map_err(|_| rusqlite::Error::InvalidQuery)?;
            if let Some(pin) = &self.0.initial_declaration_digest {
                tx.execute(
                    "INSERT INTO initial_orders_observation (operation, target, ddl, body, declaration)
                     VALUES (?1, ?2, ?3, ?4, ?5)",
                    params![operation, target, ddl, body, pin],
                )?;
                observation.declaration_digest = Some(pin.clone());
            } else {
                tx.execute(
                    "INSERT INTO initial_orders_observation (operation, target, ddl, body)
                     VALUES (?1, ?2, ?3, ?4)",
                    params![operation, target, ddl, body],
                )?;
            }
            Some(observation)
        } else {
            None
        };
        let saved = confirmation(binding, changed as u64, observation.as_ref())
            .map_err(|_| rusqlite::Error::InvalidQuery)?;
        tx.execute(
            "INSERT INTO receipts VALUES (?1, ?2)",
            params![operation, saved.canonical_json()],
        )?;
        tx.commit()
    }
}

impl OriginalReader {
    pub(super) fn open(
        path: &Path,
        binding: &Binding,
        association: Option<&Association>,
    ) -> Result<Self, Error> {
        open(path, binding, association, OpenFlags::SQLITE_OPEN_READ_ONLY).map(Self)
    }

    pub(super) fn read(
        &self,
        binding: &Binding,
    ) -> Result<(ConsumptionConfirmation, Option<Observation>), Error> {
        if binding.identity != self.0.exact {
            return Err(UNCONFIRMED);
        }
        if let Some(target) = &self.0.initial_observation_target {
            let (raw, observation) = orders_target::read_retained(
                &self.0.conn,
                &binding.identity,
                binding.intent.operation(),
            )
            .map_err(|_| UNCONFIRMED)?;
            if &observation.identity != target
                || observation.declaration_digest != self.0.initial_declaration_digest
            {
                return Err(UNCONFIRMED);
            }
            return Ok((
                parse_confirmation(binding, &raw, Some(&observation))?,
                Some(observation),
            ));
        }
        // Bound the read even if a provisioned DB has a bad receipt.
        let raw: String = self
            .0
            .conn
            .query_row(
                "SELECT confirmation FROM receipts WHERE operation = ?1
                 AND length(CAST(confirmation AS BLOB)) <= ?2
                 AND (SELECT identity FROM merge_binding WHERE singleton = 1) = ?3",
                params![
                    binding.intent.operation(),
                    super::endpoint::MAX_RECEIPT as i64,
                    self.0.anchor
                ],
                |row| row.get(0),
            )
            .map_err(|_| UNCONFIRMED)?;
        Ok((parse_confirmation(binding, &raw, None)?, None))
    }
}

fn confirmation(
    binding: &Binding,
    count: u64,
    observation: Option<&Observation>,
) -> Result<ConsumptionConfirmation, Error> {
    let digest = if let Some(observation) = observation {
        observation.receipt_digest(
            &binding.identity,
            binding.intent.operation(),
            binding.intent.selection_digest(),
            count,
        )?
    } else {
        blob_digest(format!("{ADAPTER}\0{}\0{count}", binding.intent.canonical_json()).as_bytes())
    };
    ConsumptionConfirmation::for_intent(&binding.intent, &digest, count)
}

pub(super) fn parse_confirmation(
    binding: &Binding,
    raw: &str,
    observation: Option<&Observation>,
) -> Result<ConsumptionConfirmation, Error> {
    let saved = ConsumptionConfirmation::parse_retained(raw, &binding.deployment.namespace)
        .map_err(|_| UNCONFIRMED)?;
    if saved.changed_rows() > 1
        || saved
            != confirmation(binding, saved.changed_rows(), observation).map_err(|_| UNCONFIRMED)?
    {
        return Err(UNCONFIRMED);
    }
    Ok(saved)
}
