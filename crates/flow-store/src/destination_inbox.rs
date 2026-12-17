//! Bounded SQLite destination for protected consumption. The fixed orders
//! format also appends normalized rows in the original delivery transaction.
//!
//! Trust the local database and its directory; use one authoritative file per
//! pinned scope. Do not replace or roll back that file under the same scope. This
//! module does not manage incarnation changes or authorize native dispatch.

use flow_model::{
    identity::blob_digest,
    native_consumption::{ConsumptionConfirmation, ProtectedConsumptionIntent},
    native_task::valid_digest,
    protected_admission::{WriteScope, WriteSet},
};
use rusqlite::{Connection, OpenFlags, OptionalExtension, TransactionBehavior, params};
use std::{fmt, fs::OpenOptions, path::Path, time::Duration};

pub mod orders;

const APPLICATION_ID: i32 = 0x5246_4942; // RFIB
const FORMAT_VERSION: i32 = 2;
const CONFIG_SCHEMA: &str = "CREATE TABLE inbox_config (
        singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
        scope_digest TEXT NOT NULL,
        writes TEXT NOT NULL
    ) STRICT";
const TERMINAL_SCHEMA: &str = "CREATE TABLE inbox_terminal (
        operation TEXT PRIMARY KEY,
        intent TEXT NOT NULL,
        confirmation TEXT,
        stop_digest TEXT,
        CHECK ((confirmation IS NULL) <> (stop_digest IS NULL))
    ) STRICT, WITHOUT ROWID";
const DELIVERY_SCHEMA: &str = "CREATE TABLE inbox_delivery (
        operation TEXT NOT NULL REFERENCES inbox_terminal(operation),
        ordinal INTEGER NOT NULL CHECK (ordinal >= 0),
        materialization TEXT NOT NULL UNIQUE,
        PRIMARY KEY (operation, ordinal)
    ) STRICT, WITHOUT ROWID";

/// Errors expose categories only: never include paths, SQL, intent or receipt bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InboxError {
    Io,
    Sqlite,
    Format,
    BindingMismatch,
    InvalidIntent,
    ReadOnly,
    OperationConflict,
    OperationStopped,
    ApplicationConflict,
    InconsistentTerminal,
}

impl fmt::Display for InboxError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Io => "destination inbox filesystem operation failed",
            Self::Sqlite => "destination inbox SQLite operation failed",
            Self::Format => "unsupported destination inbox format or journal mode",
            Self::BindingMismatch => "destination inbox scope or write set mismatch",
            Self::InvalidIntent => "invalid destination inbox intent",
            Self::ReadOnly => "destination inbox opened read-only",
            Self::OperationConflict => {
                "destination inbox operation already bound to a different intent"
            }
            Self::OperationStopped => "destination inbox operation is permanently stopped",
            Self::ApplicationConflict => "destination inbox materialization already delivered",
            Self::InconsistentTerminal => "destination inbox terminal evidence is inconsistent",
        })
    }
}

impl std::error::Error for InboxError {}

impl From<rusqlite::Error> for InboxError {
    fn from(_: rusqlite::Error) -> Self {
        Self::Sqlite
    }
}

type Result<T> = std::result::Result<T, InboxError>;

/// The two mutually exclusive terminal outcomes in the pinned inbox.
/// A stop says nothing about whether the worker ran or caused other effects.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InboxTerminal {
    Delivered(ConsumptionConfirmation),
    Stopped { assessment_digest: String },
}

struct Binding {
    scope_digest: String,
    writes: WriteSet,
    encoded_writes: String,
    orders: Option<orders::Target>,
}

impl Binding {
    fn new(scope_digest: &str, writes: &WriteSet, orders: Option<orders::Target>) -> Result<Self> {
        if !valid_digest(scope_digest) || writes.scopes().is_empty() {
            return Err(InboxError::BindingMismatch);
        }
        let scopes: Vec<_> = writes
            .scopes()
            .iter()
            .map(|scope| match scope {
                WriteScope::Asset { asset, partition } => (
                    "asset",
                    asset.as_str(),
                    partition.as_ref().map(|p| p.as_str()),
                ),
                WriteScope::Resource(id) => ("resource", id.as_str(), None),
            })
            .collect();
        Ok(Self {
            scope_digest: scope_digest.into(),
            writes: writes.clone(),
            encoded_writes: serde_json::to_string(&(writes.namespace().as_str(), scopes))
                .expect("bounded write set"),
            orders,
        })
    }

    fn format(&self) -> i32 {
        match self.orders {
            None => FORMAT_VERSION,
            Some(orders::Target::Audit) => orders::FORMAT,
            Some(orders::Target::Merge) => orders::merge::FORMAT,
        }
    }

    fn check(&self, conn: &Connection) -> Result<()> {
        let matches: bool = conn.query_row(
            "SELECT EXISTS (SELECT 1 FROM inbox_config
             WHERE singleton = 1 AND scope_digest = ?1 AND writes = ?2)",
            params![self.scope_digest, self.encoded_writes],
            |row| row.get(0),
        )?;
        if !matches {
            return Err(InboxError::BindingMismatch);
        }
        Ok(())
    }

    fn intent_json(&self, intent: &ProtectedConsumptionIntent) -> Result<String> {
        let raw = intent.canonical_json();
        ProtectedConsumptionIntent::parse_retained(&raw, self.writes.namespace().as_str())
            .map_err(|_| InboxError::InvalidIntent)?;
        if intent.scope_digest() != self.scope_digest {
            return Err(InboxError::BindingMismatch);
        }
        Ok(raw)
    }

    fn confirmation(
        &self,
        intent: &ProtectedConsumptionIntent,
        raw_intent: &str,
        effect: Option<(&str, u64)>,
    ) -> Result<ConsumptionConfirmation> {
        // The receipt binds the exact intent (including ordered deliveries),
        // fixed destination scope and every configured write scope. It proves
        // nothing by itself; lookup checks the terminal and the delivery rows.
        let (receipt, changed_rows) = match effect {
            None => (
                self.evidence_digest("rustflow/destination-inbox/receipt/v1", raw_intent),
                intent.inputs().len() as u64,
            ),
            Some((version, count)) => (
                blob_digest(
                    &serde_json::to_vec(&(
                        if self.orders == Some(orders::Target::Merge) {
                            "rustflow/destination-inbox/orders-merge-receipt/v1"
                        } else {
                            "rustflow/destination-inbox/orders-receipt/v1"
                        },
                        &self.scope_digest,
                        &self.encoded_writes,
                        raw_intent,
                        version,
                    ))
                    .map_err(|_| InboxError::InvalidIntent)?,
                ),
                count,
            ),
        };
        ConsumptionConfirmation::for_intent(intent, &receipt, changed_rows)
            .map_err(|_| InboxError::InvalidIntent)
    }

    fn evidence_digest(&self, domain: &str, raw_intent: &str) -> String {
        blob_digest(
            &serde_json::to_vec(&(domain, &self.scope_digest, &self.encoded_writes, raw_intent))
                .expect("bounded destination inbox receipt"),
        )
    }
}

pub struct Inbox {
    conn: Connection,
    binding: Binding,
    writable: bool,
}

impl Inbox {
    /// Create a new inbox, never adopting or overwriting an existing file.
    pub fn initialize(path: &Path, scope_digest: &str, writes: &WriteSet) -> Result<Self> {
        Self::initialize_bound(path, Binding::new(scope_digest, writes, None)?)
    }

    pub fn initialize_orders(
        path: &Path,
        scope_digest: &str,
        writes: &WriteSet,
        target: orders::Target,
    ) -> Result<Self> {
        Self::initialize_bound(path, Binding::new(scope_digest, writes, Some(target))?)
    }

    fn initialize_bound(path: &Path, binding: Binding) -> Result<Self> {
        if path == Path::new(":memory:") {
            return Err(InboxError::Format);
        }
        let mut file = OpenOptions::new();
        file.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            file.mode(0o600);
        }
        file.open(path).map_err(|_| InboxError::Io)?;
        let mut conn = connect(path, true)?;
        check_wal(&conn.query_row("PRAGMA journal_mode = WAL", [], |row| {
            row.get::<_, String>(0)
        })?)?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        for ddl in [CONFIG_SCHEMA, TERMINAL_SCHEMA, DELIVERY_SCHEMA] {
            tx.execute_batch(ddl)?;
        }
        match binding.orders {
            Some(orders::Target::Audit) => {
                tx.execute_batch(orders::SCHEMA)?;
                orders::observe_schema(&tx)?;
            }
            Some(orders::Target::Merge) => orders::merge::initialize(&tx)?,
            None => (),
        }
        tx.pragma_update(None, "application_id", APPLICATION_ID)?;
        tx.pragma_update(None, "user_version", binding.format())?;
        tx.execute(
            "INSERT INTO inbox_config VALUES (1, ?1, ?2)",
            params![binding.scope_digest, binding.encoded_writes],
        )?;
        tx.commit()?;
        Ok(Self {
            conn,
            binding,
            writable: true,
        })
    }

    /// Open an existing, exactly configured inbox for appends and lookups.
    pub fn open_writer(path: &Path, scope_digest: &str, writes: &WriteSet) -> Result<Self> {
        Self::open(path, Binding::new(scope_digest, writes, None)?, true)
    }

    /// Open an existing, exactly configured inbox with SQLite read-only access.
    /// SQLite can still manage WAL/SHM coordination sidecars.
    pub fn open_reader(path: &Path, scope_digest: &str, writes: &WriteSet) -> Result<Self> {
        Self::open(path, Binding::new(scope_digest, writes, None)?, false)
    }

    pub fn open_orders(
        path: &Path,
        scope_digest: &str,
        writes: &WriteSet,
        target: orders::Target,
        writable: bool,
    ) -> Result<Self> {
        Self::open(
            path,
            Binding::new(scope_digest, writes, Some(target))?,
            writable,
        )
    }

    fn open(path: &Path, binding: Binding, writable: bool) -> Result<Self> {
        let conn = connect_bound(path, &binding, writable)?;
        match binding.orders {
            Some(orders::Target::Audit) => {
                orders::observe_schema(&conn)?;
            }
            Some(orders::Target::Merge) => {
                orders::merge::observe_schema(&conn)?;
            }
            None => (),
        }
        Ok(Self {
            conn,
            binding,
            writable,
        })
    }

    /// Project one historical stock merge effect from a trusted destination
    /// file. The caller must supply the original accepted native confirmation
    /// and reader pins from its exact selection. Current business DDL and rows
    /// are unnecessary, including after a subsequent merge or schema change.
    pub fn read_orders_merge_observation(
        path: &Path,
        writes: &WriteSet,
        pins: &orders::ReaderPins,
        confirmation: &ConsumptionConfirmation,
    ) -> Result<orders::merge::TargetObservation> {
        let [input] = confirmation.applied() else {
            return Err(InboxError::InvalidIntent);
        };
        let intent = ProtectedConsumptionIntent::for_staged_materialization(
            confirmation.scope(),
            confirmation.operation(),
            confirmation.selection_digest(),
            input,
        )
        .map_err(|_| InboxError::InvalidIntent)?;
        let binding = Binding::new(&intent.scope_digest(), writes, Some(orders::Target::Merge))?;
        let raw = binding.intent_json(&intent)?;
        let conn = connect_bound(path, &binding, false)?;
        let tx = conn.unchecked_transaction()?;
        binding.check(&tx)?;
        let found = verify_terminal(
            &tx,
            &binding,
            &intent,
            &raw,
            Some(pins),
            orders::merge::retained_effect,
        )?;
        let Some(VerifiedTerminal {
            terminal: InboxTerminal::Delivered(expected),
            merge: Some(observation),
        }) = found
        else {
            return Err(InboxError::InconsistentTerminal);
        };
        if &expected != confirmation {
            return Err(InboxError::InconsistentTerminal);
        }
        tx.commit()?;
        Ok(observation)
    }

    /// Arbitrate the stable operation, then append one delivery per exact input.
    /// A duplicate with identical binding returns the original confirmation
    /// without writes. Changes or any repeated input reject the entire append.
    pub fn apply(
        &mut self,
        intent: &ProtectedConsumptionIntent,
        writes: &WriteSet,
    ) -> Result<ConsumptionConfirmation> {
        self.apply_bound(intent, writes, None)
    }

    pub fn apply_orders(
        &mut self,
        intent: &ProtectedConsumptionIntent,
        writes: &WriteSet,
        batch: &orders::Batch,
    ) -> Result<ConsumptionConfirmation> {
        self.apply_bound(intent, writes, Some(batch))
    }

    fn apply_bound(
        &mut self,
        intent: &ProtectedConsumptionIntent,
        writes: &WriteSet,
        batch: Option<&orders::Batch>,
    ) -> Result<ConsumptionConfirmation> {
        if !self.writable {
            return Err(InboxError::ReadOnly);
        }
        if *writes != self.binding.writes
            || self.binding.orders.is_some() != batch.is_some()
            || (batch.is_some() && intent.inputs().len() != 1)
        {
            return Err(InboxError::BindingMismatch);
        }
        let raw = self.binding.intent_json(intent)?;
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        self.binding.check(&tx)?;
        let reader_pins = batch.map(|batch| &batch.pins);
        if let Some(original) = lookup_terminal(&tx, &self.binding, intent, &raw, reader_pins)? {
            let InboxTerminal::Delivered(original) = original else {
                return Err(InboxError::OperationStopped);
            };
            let matches = match self.binding.orders.zip(batch) {
                Some((orders::Target::Audit, batch)) => {
                    let effect = orders::Effect::apply(
                        &tx,
                        intent.operation(),
                        orders::Target::Audit,
                        batch,
                    )?;
                    self.binding
                        .confirmation(intent, &raw, Some(effect.proof()))?
                        == original
                }
                Some((orders::Target::Merge, batch)) => {
                    orders::merge::matches_submission(&tx, intent.operation(), batch)?
                }
                None => true,
            };
            if !matches {
                return Err(InboxError::OperationConflict);
            }
            tx.commit()?;
            return Ok(original);
        }

        let effect = self
            .binding
            .orders
            .zip(batch)
            .map(|(target, batch)| orders::Effect::apply(&tx, intent.operation(), target, batch))
            .transpose()?;
        let confirmation =
            self.binding
                .confirmation(intent, &raw, effect.as_ref().map(orders::Effect::proof))?;
        tx.execute(
            "INSERT INTO inbox_terminal (operation, intent, confirmation) VALUES (?1, ?2, ?3)",
            params![intent.operation(), raw, confirmation.canonical_json()],
        )?;
        if let Some((effect, pins)) = effect.as_ref().zip(reader_pins) {
            effect.insert(&tx, intent.operation(), pins)?;
        }
        {
            let mut insert = tx.prepare(
                "INSERT INTO inbox_delivery VALUES (?1, ?2, ?3)
                 ON CONFLICT (materialization) DO NOTHING",
            )?;
            for (ordinal, input) in intent.inputs().iter().enumerate() {
                if insert.execute(params![intent.operation(), ordinal as i64, input])? != 1 {
                    return Err(InboxError::ApplicationConflict);
                }
            }
        }
        if lookup_terminal(&tx, &self.binding, intent, &raw, reader_pins)?
            != Some(InboxTerminal::Delivered(confirmation.clone()))
        {
            return Err(InboxError::InconsistentTerminal);
        }
        tx.commit()?;
        Ok(confirmation)
    }

    /// Trusted destination mutation. Permanently seal this exact operation
    /// against delivery if it has not committed. If delivery won, return its
    /// verified receipt instead. Only a committed stop prevents late delivery;
    /// it neither stops the executor nor changes native admission or holds.
    pub fn stop_if_undelivered(
        &mut self,
        intent: &ProtectedConsumptionIntent,
        writes: &WriteSet,
    ) -> Result<InboxTerminal> {
        if !self.writable || self.binding.orders.is_some() {
            return Err(InboxError::ReadOnly);
        }
        if *writes != self.binding.writes {
            return Err(InboxError::BindingMismatch);
        }
        let raw = self.binding.intent_json(intent)?;
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        self.binding.check(&tx)?;
        if let Some(original) = lookup_terminal(&tx, &self.binding, intent, &raw, None)? {
            tx.commit()?;
            return Ok(original);
        }
        let assessment_digest = stop_digest(&self.binding, &raw);
        tx.execute(
            "INSERT INTO inbox_terminal (operation, intent, stop_digest) VALUES (?1, ?2, ?3)",
            params![intent.operation(), raw, assessment_digest],
        )?;
        let stopped = InboxTerminal::Stopped { assessment_digest };
        if lookup_terminal(&tx, &self.binding, intent, &raw, None)?.as_ref() != Some(&stopped) {
            return Err(InboxError::InconsistentTerminal);
        }
        tx.commit()?;
        Ok(stopped)
    }

    /// Verify the exact terminal intent, canonical confirmation and actual
    /// delivery rows in one snapshot. Absence is not a fence or permission to retry.
    pub fn lookup(
        &self,
        intent: &ProtectedConsumptionIntent,
    ) -> Result<Option<ConsumptionConfirmation>> {
        Ok(match self.terminal(intent)? {
            Some(InboxTerminal::Delivered(confirmation)) => Some(confirmation),
            _ => None,
        })
    }

    /// Reopen an orders receipt using the reader pins from the exact native
    /// selection, independently of the destination's stored effect.
    pub fn lookup_orders(
        &self,
        intent: &ProtectedConsumptionIntent,
        pins: &orders::ReaderPins,
    ) -> Result<Option<ConsumptionConfirmation>> {
        Ok(match self.terminal_bound(intent, Some(pins))? {
            Some(InboxTerminal::Delivered(confirmation)) => Some(confirmation),
            _ => None,
        })
    }

    /// Verify which terminal record won, in one read snapshot. Neither absence
    /// nor a digest in isolation is proof of stop.
    pub fn terminal(&self, intent: &ProtectedConsumptionIntent) -> Result<Option<InboxTerminal>> {
        self.terminal_bound(intent, None)
    }

    fn terminal_bound(
        &self,
        intent: &ProtectedConsumptionIntent,
        pins: Option<&orders::ReaderPins>,
    ) -> Result<Option<InboxTerminal>> {
        let raw = self.binding.intent_json(intent)?;
        let tx = self.conn.unchecked_transaction()?;
        self.binding.check(&tx)?;
        let found = lookup_terminal(&tx, &self.binding, intent, &raw, pins)?;
        tx.commit()?;
        Ok(found)
    }

    /// Count physical delivery rows for inspection, not as evidence of finality.
    pub fn effect_count(&self) -> Result<u64> {
        let count: i64 = self
            .conn
            .query_row("SELECT count(*) FROM inbox_delivery", [], |row| row.get(0))?;
        u64::try_from(count).map_err(|_| InboxError::Sqlite)
    }
}

fn connect_bound(path: &Path, binding: &Binding, writable: bool) -> Result<Connection> {
    let conn = connect(path, writable)?;
    let app: i32 = conn.pragma_query_value(None, "application_id", |row| row.get(0))?;
    let version: i32 = conn.pragma_query_value(None, "user_version", |row| row.get(0))?;
    if (app, version) != (APPLICATION_ID, binding.format()) {
        return Err(InboxError::Format);
    }
    check_wal(&conn.pragma_query_value(None, "journal_mode", |row| row.get::<_, String>(0))?)?;
    binding.check(&conn)?;
    Ok(conn)
}

fn connect(path: &Path, writable: bool) -> Result<Connection> {
    let access = if writable {
        OpenFlags::SQLITE_OPEN_READ_WRITE
    } else {
        OpenFlags::SQLITE_OPEN_READ_ONLY
    };
    let conn = Connection::open_with_flags(path, access)?;
    conn.busy_timeout(Duration::from_secs(5))?;
    conn.execute_batch("PRAGMA trusted_schema = OFF; PRAGMA foreign_keys = ON;")?;
    if writable {
        conn.pragma_update(None, "synchronous", "FULL")?;
    }
    Ok(conn)
}

fn check_wal(mode: &str) -> Result<()> {
    if mode != "wal" {
        return Err(InboxError::Format);
    }
    Ok(())
}

fn stop_digest(binding: &Binding, raw_intent: &str) -> String {
    binding.evidence_digest("rustflow/destination-inbox/no-delivery-stop/v1", raw_intent)
}

fn lookup_terminal(
    conn: &Connection,
    binding: &Binding,
    intent: &ProtectedConsumptionIntent,
    raw_intent: &str,
    pins: Option<&orders::ReaderPins>,
) -> Result<Option<InboxTerminal>> {
    Ok(verify_terminal(
        conn,
        binding,
        intent,
        raw_intent,
        pins,
        orders::merge::verified_effect,
    )?
    .map(|found| found.terminal))
}

struct VerifiedTerminal {
    terminal: InboxTerminal,
    merge: Option<orders::merge::TargetObservation>,
}

fn verify_terminal(
    conn: &Connection,
    binding: &Binding,
    intent: &ProtectedConsumptionIntent,
    raw_intent: &str,
    pins: Option<&orders::ReaderPins>,
    read_merge: fn(&Connection, &str, &orders::ReaderPins) -> Result<orders::merge::Effect>,
) -> Result<Option<VerifiedTerminal>> {
    if binding.orders.is_some() != pins.is_some() {
        return Err(InboxError::BindingMismatch);
    }
    let stored: Option<(String, Option<String>, Option<String>)> = conn
        .query_row(
            "SELECT intent, confirmation, stop_digest FROM inbox_terminal WHERE operation = ?1",
            [intent.operation()],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()?;
    let mut delivery = conn.prepare(
        "SELECT ordinal, materialization FROM inbox_delivery WHERE operation = ?1 ORDER BY ordinal",
    )?;
    let mut rows = delivery.query([intent.operation()])?;
    let Some((stored_intent, stored_confirmation, stored_stop)) = stored else {
        return if rows.next()?.is_some() {
            Err(InboxError::InconsistentTerminal)
        } else {
            Ok(None)
        };
    };
    if stored_intent != raw_intent {
        return Err(InboxError::OperationConflict);
    }
    let stored_confirmation = match (stored_confirmation, stored_stop) {
        (Some(confirmation), None) => confirmation,
        (None, Some(assessment_digest))
            if assessment_digest == stop_digest(binding, raw_intent) && rows.next()?.is_none() =>
        {
            return Ok(Some(VerifiedTerminal {
                terminal: InboxTerminal::Stopped { assessment_digest },
                merge: None,
            }));
        }
        _ => return Err(InboxError::InconsistentTerminal),
    };
    let mut merge = None;
    let expected = match binding.orders.zip(pins) {
        Some((orders::Target::Audit, pins)) => {
            let (version, count) = orders::verified_version(conn, intent.operation(), pins)?;
            binding.confirmation(intent, raw_intent, Some((&version, count)))?
        }
        Some((orders::Target::Merge, pins)) => {
            let effect = read_merge(conn, intent.operation(), pins)?;
            let expected = binding.confirmation(intent, raw_intent, Some(effect.proof()))?;
            merge = Some(effect.into_observation());
            expected
        }
        None => binding.confirmation(intent, raw_intent, None)?,
    };
    if stored_confirmation != expected.canonical_json() {
        return Err(InboxError::InconsistentTerminal);
    }
    for (ordinal, input) in intent.inputs().iter().enumerate() {
        let row = rows.next()?.ok_or(InboxError::InconsistentTerminal)?;
        if row.get::<_, i64>(0)? != ordinal as i64 || row.get_ref(1)?.as_str().ok() != Some(input) {
            return Err(InboxError::InconsistentTerminal);
        }
    }
    if rows.next()?.is_some() {
        return Err(InboxError::InconsistentTerminal);
    }
    Ok(Some(VerifiedTerminal {
        terminal: InboxTerminal::Delivered(expected),
        merge,
    }))
}

#[cfg(all(test, target_os = "linux"))]
mod tests;
