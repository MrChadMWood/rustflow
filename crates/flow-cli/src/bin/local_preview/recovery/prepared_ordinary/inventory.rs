//! Test-only inventory in the original deployment database. No installed selector.

use super::*;
use flow_model::native_task::Admission;
use flow_store_postgres::owned_control::{
    FixtureEndpoint, FixtureMode, FixtureSql, PeerStartup, fixture_allocate_original_ordinary,
    fixture_transaction,
};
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

#[derive(Debug, PartialEq, Eq)]
pub(in crate::runner) enum Retirement {
    Retired,
    AlreadyRetired,
}

#[derive(Debug)]
pub(in crate::runner) enum InventoryError {
    Unacknowledged,
    StartupExhausted,
    InvalidRecord,
    Denied,
    NoPublisherBinding,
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
    fn from(error: PostgresError) -> Self {
        match error {
            PostgresError::StartupExhausted => Self::StartupExhausted,
            PostgresError::Rejected(flow_model::native_task::Rejection::Stale) => Self::Denied,
            _ => Self::Unacknowledged,
        }
    }
}

type Result<T> = std::result::Result<T, InventoryError>;

pub(in crate::runner) struct Inventory<'a> {
    pub(in crate::runner) socket: &'a Path,
    pub(in crate::runner) config: &'a Config,
}

impl<'a> From<&Inventory<'a>> for FixtureEndpoint<'a> {
    fn from(inventory: &Inventory<'a>) -> Self {
        Self::Unix(inventory.into())
    }
}

impl<'a> From<&Inventory<'a>> for PeerStartup<'a> {
    fn from(inventory: &Inventory<'a>) -> Self {
        Self::legacy_fixture(inventory.socket, inventory.config)
    }
}

pub(in crate::runner) fn initialize(client: &mut impl postgres::GenericClient) -> Result<()> {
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
        );
        {}"#,
        include_str!("inventory.sql"),
        max_record = WIRE.bytes,
    ))?;
    Ok(())
}

/// Deployment-owner inputs only. Allocate a fresh, peer-mapped role under the
/// native live fence, bind it to the exact operation and only then enable login.
/// An uncertain result cannot authorize publication or another allocation.
/// This provisions no SCRAM verifier, so the issuer remains Unix-only.
pub(in crate::runner) fn allocate_original_publisher<'a>(
    owner: impl Into<PeerStartup<'a>>,
    publisher_login: &str,
    admission: &Admission,
    confirmed_until_ms: i64,
    stable_commit: &str,
    prepared: &PreparedOrdinary,
    until: Instant,
) -> Result<()> {
    allocate_publisher(
        owner.into(),
        publisher_login,
        admission,
        confirmed_until_ms,
        stable_commit,
        prepared,
        until,
        None,
    )
}

#[cfg(feature = "operator-publication-owner")]
#[expect(
    clippy::too_many_arguments,
    reason = "keep distinct owner pins and deadline explicit"
)]
pub(in crate::runner) fn allocate_cluster_publisher(
    owner: PeerStartup<'_>,
    publisher_login: &str,
    admission: &Admission,
    confirmed_until_ms: i64,
    stable_commit: &str,
    prepared: &PreparedOrdinary,
    until: Instant,
    cluster: &str,
) -> Result<()> {
    allocate_publisher(
        owner,
        publisher_login,
        admission,
        confirmed_until_ms,
        stable_commit,
        prepared,
        until,
        Some(cluster),
    )
}

#[allow(clippy::too_many_arguments)]
fn allocate_publisher(
    owner: PeerStartup<'_>,
    publisher_login: &str,
    admission: &Admission,
    confirmed_until_ms: i64,
    stable_commit: &str,
    prepared: &PreparedOrdinary,
    until: Instant,
    cluster: Option<&str>,
) -> Result<()> {
    // PostgreSQL truncates identifiers past 63 bytes. Accept only exact ASCII
    // fixture names and quote them even though the grammar is restricted.
    let name = publisher_login.as_bytes();
    if name.len() > 63
        || !name.first().is_some_and(u8::is_ascii_lowercase)
        || !name
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'_')
        || prepared.completion.fence != admission.fence
        || prepared.completion.commit != stable_commit
    {
        return Err(InventoryError::Denied);
    }
    let record = prepared
        .canonical_bytes()
        .map_err(|_| InventoryError::InvalidRecord)?;
    let digest = identity::sha256_bytes(&record);
    let deployment = &admission.fence.deployment;
    fixture_allocate_original_ordinary(
        owner,
        admission,
        confirmed_until_ms,
        until,
        |tx, expires| {
            durable(tx)?;
            if let Some(expected) = cluster {
                let row = tx.query_one(
                    "SELECT system_identifier::text FROM pg_control_system()",
                    &[],
                )?;
                if row.try_get::<_, &str>(0)? != expected {
                    return Err(InventoryError::WrongDeployment);
                }
            }
            // Plain CREATE, never adopt or re-enable a preexisting role. All
            // role/catalog mutations and the binding share the same COMMIT.
            let role = format!("\"{publisher_login}\"");
            tx.batch_execute(&format!("CREATE ROLE {role} NOLOGIN"))?;
            let row = tx.query_one(
                "SELECT pg_catalog.quote_ident(pg_catalog.current_database())",
                &[],
            )?;
            let database: &str = row.try_get(0)?;
            tx.batch_execute(&format!(
                "GRANT CONNECT ON DATABASE {database} TO {role};
                 GRANT USAGE ON SCHEMA flow_prepared_ordinary_test TO {role};
                 GRANT EXECUTE ON FUNCTION flow_prepared_ordinary_test.publish(bytea) TO {role}"
            ))?;
            let inserted = tx.execute(
            "INSERT INTO flow_prepared_ordinary_test.publisher
                (role_oid, role_name, namespace, incarnation, attempt, commit_key, digest, expires_ms)
             SELECT r.oid, r.rolname, $2, $3, $4, $5, $6, $7 FROM pg_catalog.pg_roles r
             WHERE r.rolname::text COLLATE \"C\" = $1 AND NOT r.rolcanlogin AND NOT r.rolsuper AND NOT r.rolcreaterole
               AND NOT r.rolcreatedb AND NOT r.rolreplication AND NOT r.rolbypassrls
               AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_auth_members WHERE member = r.oid OR roleid = r.oid)",
            &[&publisher_login, &deployment.namespace, &deployment.incarnation, &admission.fence.attempt, &stable_commit, &&digest[..], &expires],
        )?;
            if inserted != 1 {
                return Err(InventoryError::Denied);
            }
            tx.batch_execute(&format!("ALTER ROLE {role} LOGIN"))?;
            Ok(())
        },
    )
}

/// Deployment owner only. Take the trusted original scope, not a login name,
/// producer envelope, or live fence. Recover only an already-bound publisher.
/// Keep the binding as a tombstone; this result conveys no acceptance authority.
pub(in crate::runner) fn retire_bound_publisher<'a>(
    owner: impl Into<PeerStartup<'a>>,
    deployment: &Deployment,
    attempt: &str,
    commit: &str,
    until: Instant,
) -> Result<Retirement> {
    if ![
        deployment.namespace.as_str(),
        deployment.incarnation.as_str(),
        attempt,
        commit,
    ]
    .into_iter()
    .all(valid_key)
    {
        return Err(InventoryError::InvalidRecord);
    }
    fixture_transaction(
        owner.into().into(),
        FixtureMode::Publish,
        until,
        SETTINGS,
        |tx| {
            durable(tx)?;
            // Order against both publication (FOR SHARE) and another retire.
            // A miss may race allocation's COMMIT. Never guess a role.
            let Some(binding) = tx.query_opt(
            "SELECT role_oid, role_name::text, retired FROM flow_prepared_ordinary_test.publisher
                 WHERE namespace = $1 AND incarnation = $2 AND attempt = $3 AND commit_key = $4
                 FOR UPDATE",
            &[
                &deployment.namespace,
                &deployment.incarnation,
                &attempt,
                &commit,
            ],
        )?
        else {
            return Err(InventoryError::NoPublisherBinding);
        };
            let oid: u32 = binding.try_get(0)?;
            let name: &str = binding.try_get(1)?;
            let retired: bool = binding.try_get(2)?;
            // ALTER ROLE takes a name, not an OID. Exclude concurrent role DDL
            // between the identity check and ALTER in this disposable cluster.
            tx.batch_execute("LOCK TABLE pg_catalog.pg_authid IN SHARE ROW EXCLUSIVE MODE")?;
            let role = tx
            .query_opt(
                "SELECT rolcanlogin, pg_catalog.quote_ident(rolname::text) FROM pg_catalog.pg_roles
                 WHERE oid = $1 AND rolname::text COLLATE \"C\" = $2",
                &[&oid, &name],
            )?
            .ok_or(InventoryError::Conflict)?;
            match (retired, role.try_get::<_, bool>(0)?) {
                (true, false) => return Ok(Retirement::AlreadyRetired),
                (false, true) => (),
                _ => return Err(InventoryError::Conflict),
            }
            let quoted: &str = role.try_get(1)?;
            tx.batch_execute(&format!("ALTER ROLE {quoted} NOLOGIN"))?;
            let changed = tx.execute(
                "UPDATE flow_prepared_ordinary_test.publisher SET retired = true
                 WHERE role_oid = $1 AND NOT retired",
                &[&oid],
            )?;
            if changed != 1 {
                return Err(InventoryError::Conflict);
            }
            Ok(Retirement::Retired)
        },
    )
}

/// The publisher only sends canonical bytes. The authenticated login selects
/// the immutable owner binding; SQL takes no role or operation selector.
pub(in crate::runner) fn publish_bound<'a>(
    publisher: impl Into<PeerStartup<'a>>,
    prepared: &PreparedOrdinary,
    until: Instant,
) -> Result<Publication> {
    let record = prepared
        .canonical_bytes()
        .map_err(|_| InventoryError::InvalidRecord)?;
    fixture_transaction(
        publisher.into().into(),
        FixtureMode::Publish,
        until,
        SETTINGS,
        |tx| {
            tx.batch_execute("SET LOCAL synchronous_commit = 'on'")?;
            let row = tx.query_one("SELECT flow_prepared_ordinary_test.publish($1)", &[&record])?;
            publication(row.try_get(0)?)
        },
    )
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
        inventory.into(),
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
    let row = tx.query_one(
        "SELECT flow_prepared_ordinary_test.pin_exact($1, $2, $3, $4, $5, NULL)",
        &[
            &deployment.namespace,
            &deployment.incarnation,
            &commit,
            &record,
            &&digest[..],
        ],
    )?;
    publication(row.try_get(0)?)
}

fn publication(decision: &str) -> Result<Publication> {
    match decision {
        "fresh" => Ok(Publication::Fresh),
        "repeat" => Ok(Publication::ExactRepeat),
        "denied" => Err(InventoryError::Denied),
        "conflict" => Err(InventoryError::Conflict),
        "wrong-deployment" => Err(InventoryError::WrongDeployment),
        "full" => Err(InventoryError::Full),
        "durability-disabled" => Err(InventoryError::DurabilityDisabled),
        _ => Err(InventoryError::Unacknowledged),
    }
}

fn durable(tx: &mut dyn FixtureSql) -> Result<()> {
    tx.batch_execute("SET LOCAL synchronous_commit = 'on'")?;
    if !tx
        .query_one("SELECT current_setting('fsync') = 'on'", &[])?
        .get::<_, bool>(0)
    {
        return Err(InventoryError::DurabilityDisabled);
    }
    Ok(())
}

/// Discover by original scoped operation against the trusted DB, not a pin
/// supplied by a caller. A miss might precede the publishing COMMIT.
pub(in crate::runner) fn reopen<'a>(
    inventory: impl Into<FixtureEndpoint<'a>>,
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
        inventory.into(),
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
        "SELECT 1 FROM flow_prepared_ordinary_test.deployment WHERE namespace = $1 AND incarnation = $2",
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
fn resolve<'a>(
    inventory: impl Into<FixtureEndpoint<'a>>,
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

#[cfg(test)]
#[path = "inventory_tests.rs"]
mod tests;

#[cfg(all(test, feature = "remote-pg-inventory-test"))]
#[path = "inventory_tls_tests.rs"]
mod tls_tests;
