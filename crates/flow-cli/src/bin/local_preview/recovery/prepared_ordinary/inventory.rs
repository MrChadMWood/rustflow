//! Test-only inventory in the original deployment database. No installed selector.

use super::*;
use flow_store_postgres::owned_control::{FixtureMode, FixtureSql, fixture_transaction};
use postgres::Client;
use std::path::Path;
use tokio_postgres::Config;

const CAPACITY: i32 = 64;
const SETTINGS: &str = "SET LOCAL statement_timeout = '5s';
    SET LOCAL lock_timeout = '2s'; SET LOCAL idle_in_transaction_session_timeout = '5s';";
const SELECT_PIN: &str = "SELECT record, digest FROM flow_prepared_ordinary_test.pin
    WHERE namespace = $1 AND incarnation = $2 AND commit_key = $3";

#[derive(Debug, PartialEq, Eq)]
pub(in crate::runner) enum Publication {
    Fresh,
    ExactRepeat,
}

#[derive(Debug)]
pub(in crate::runner) enum InventoryError {
    Unacknowledged,
    InvalidRecord,
    WrongDeployment,
    Conflict,
    Full,
    DurabilityDisabled,
    Oracle(PostgresError),
}

impl From<postgres::Error> for InventoryError {
    fn from(_: postgres::Error) -> Self {
        // No SQL details or envelope bytes in diagnostics, and no inferred
        // rollback on failed SQL I/O (including a missing COMMIT response).
        Self::Unacknowledged
    }
}

impl From<PostgresError> for InventoryError {
    fn from(_: PostgresError) -> Self {
        Self::Unacknowledged
    }
}

type Result<T> = std::result::Result<T, InventoryError>;

pub(in crate::runner) struct Inventory<'a> {
    pub(in crate::runner) socket: &'a Path,
    pub(in crate::runner) config: &'a Config,
}

pub(in crate::runner) fn initialize(client: &mut Client) -> Result<()> {
    // Only a disposable test provisions this table. No native migration and
    // no IF NOT EXISTS: the fixture must not adopt someone's existing table.
    client.batch_execute(&format!(
        r#"CREATE SCHEMA flow_prepared_ordinary_test;
        CREATE TABLE flow_prepared_ordinary_test.pin (
            slot integer NOT NULL UNIQUE CHECK (slot BETWEEN 1 AND {CAPACITY}),
            namespace text COLLATE "C" NOT NULL CHECK (octet_length(namespace) BETWEEN 1 AND 128),
            incarnation text COLLATE "C" NOT NULL CHECK (octet_length(incarnation) BETWEEN 1 AND 128),
            commit_key text COLLATE "C" NOT NULL CHECK (octet_length(commit_key) BETWEEN 1 AND 128),
            record bytea NOT NULL CHECK (octet_length(record) BETWEEN 1 AND {max_record}),
            digest bytea NOT NULL CHECK (octet_length(digest) = 32),
            PRIMARY KEY (namespace, incarnation, commit_key)
        );"#,
        max_record = WIRE.bytes,
    ))?;
    Ok(())
}

/// The producer gets an acknowledgment only after this transaction's COMMIT.
/// A repeat acknowledges metadata, never a fresh acceptance send. This
/// publisher cannot itself send acceptance or resume a producer.
pub(in crate::runner) fn publish(
    inventory: &Inventory<'_>,
    prepared: &PreparedOrdinary,
    until: Instant,
) -> Result<Publication> {
    fixture_transaction(
        inventory.socket,
        inventory.config,
        FixtureMode::Publish,
        until,
        SETTINGS,
        |tx| pin_in_transaction(tx, prepared),
    )
}

/// Only the still-authorized original caller can supply the send. A retained
/// pin or unknown reply cannot reopen that call, even if the pin later appears.
pub(in crate::runner) fn send_after_fresh<T>(
    publication: Result<Publication>,
    send: impl FnOnce() -> T,
) -> Result<Option<T>> {
    Ok(match publication? {
        Publication::Fresh => Some(send()),
        Publication::ExactRepeat => None,
    })
}

// This helper also lets the race test hold the original insert before COMMIT.
fn pin_in_transaction(tx: &mut dyn FixtureSql, prepared: &PreparedOrdinary) -> Result<Publication> {
    let record = prepared
        .canonical_bytes()
        .map_err(|_| InventoryError::InvalidRecord)?;
    let digest = identity::sha256_bytes(&record);
    let deployment = &prepared.completion.fence.deployment;
    let commit = &prepared.completion.commit;
    tx.batch_execute("SET LOCAL synchronous_commit = 'on'")?;
    if !tx
        .query_one("SELECT current_setting('fsync') = 'on'", &[])?
        .get::<_, bool>(0)
    {
        return Err(InventoryError::DurabilityDisabled);
    }
    if tx
        .query_opt(
            "SELECT 1 FROM flow_native_v1.deployment
         WHERE singleton AND namespace = $1 AND incarnation = $2 AND active FOR SHARE",
            &[&deployment.namespace, &deployment.incarnation],
        )?
        .is_none()
    {
        return Err(InventoryError::WrongDeployment);
    }
    // Serialize publishers, not readers. A new READ COMMITTED statement after
    // acquiring this lock sees the preceding winner and its occupied slot.
    tx.batch_execute("LOCK TABLE flow_prepared_ordinary_test.pin IN SHARE ROW EXCLUSIVE MODE")?;
    if let Some(row) = tx.query_opt(
        SELECT_PIN,
        &[&deployment.namespace, &deployment.incarnation, &commit],
    )? {
        let stored: &[u8] = row.try_get(0)?;
        let stored_digest: &[u8] = row.try_get(1)?;
        return if stored == record && stored_digest == digest {
            Ok(Publication::ExactRepeat)
        } else {
            Err(InventoryError::Conflict)
        };
    }
    let slot: i32 = tx
        .query_one(
            "SELECT COALESCE(max(slot), 0) + 1 FROM flow_prepared_ordinary_test.pin",
            &[],
        )?
        .get(0);
    if slot > CAPACITY {
        return Err(InventoryError::Full);
    }
    tx.execute(
        "INSERT INTO flow_prepared_ordinary_test.pin
         (slot, namespace, incarnation, commit_key, record, digest) VALUES ($1, $2, $3, $4, $5, $6)",
        &[&slot, &deployment.namespace, &deployment.incarnation, &commit, &record, &&digest[..]],
    )?;
    Ok(Publication::Fresh)
}

/// Discover by original scoped operation against the trusted DB, not a pin
/// supplied by a caller. A miss might precede the publishing COMMIT.
pub(in crate::runner) fn reopen(
    inventory: &Inventory<'_>,
    deployment: &Deployment,
    commit: &str,
    until: Instant,
) -> Result<Option<PreparedOrdinary>> {
    if !valid_key(&deployment.namespace)
        || !valid_key(&deployment.incarnation)
        || !valid_key(commit)
    {
        return Err(InventoryError::InvalidRecord);
    }
    fixture_transaction(
        inventory.socket,
        inventory.config,
        FixtureMode::Discover,
        until,
        SETTINGS,
        |tx| read_pin(tx, deployment, commit),
    )
}

fn read_pin(
    tx: &mut dyn FixtureSql,
    deployment: &Deployment,
    commit: &str,
) -> Result<Option<PreparedOrdinary>> {
    if tx.query_opt(
        "SELECT 1 FROM flow_native_v1.deployment WHERE singleton AND namespace = $1 AND incarnation = $2",
        &[&deployment.namespace, &deployment.incarnation],
    )?.is_none() {
        return Err(InventoryError::WrongDeployment);
    }
    let pin = tx.query_opt(
        SELECT_PIN,
        &[&deployment.namespace, &deployment.incarnation, &commit],
    )?;
    let Some(row) = pin else { return Ok(None) };
    let record: &[u8] = row.try_get(0)?;
    let digest: &[u8] = row.try_get(1)?;
    if record.is_empty() || record.len() > WIRE.bytes || identity::sha256_bytes(record) != digest {
        return Err(InventoryError::InvalidRecord);
    }
    let prepared = PreparedOrdinary::decode(record).map_err(|_| InventoryError::InvalidRecord)?;
    if &prepared.completion.fence.deployment != deployment || prepared.completion.commit != commit {
        return Err(InventoryError::InvalidRecord);
    }
    Ok(Some(prepared))
}

/// A pin and a receipt miss are both unresolved. Never verify provider bytes
/// or use the fresh acceptance port here. Pass the oracle error through as an
/// error rather than treating it as a miss.
fn resolve(
    inventory: &Inventory<'_>,
    deployment: &Deployment,
    commit: &str,
    owner: &mut Acceptance,
    until: Instant,
) -> Result<Option<Receipt>> {
    match reopen(inventory, deployment, commit, until)? {
        Some(prepared) => prepared
            .replay(owner, until)
            .map_err(InventoryError::Oracle),
        None => Ok(None),
    }
}

#[path = "inventory_tests.rs"]
mod tests;
