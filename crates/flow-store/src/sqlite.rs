//! Exact linked-engine preflight precedes any operational WAL open or enable.
use flow_model::{Error, profile::OperationalProfile};
use rusqlite::{Connection, OpenFlags, config::DbConfig, limits::Limit};
use serde_json::{Value, json};
use std::{path::Path, time::Duration};

pub const SCHEMA: &str = include_str!("schema.sql");

#[cfg(test)]
#[path = "sqlite_build_diagnostics.rs"]
pub(crate) mod build_diagnostics;

#[cfg(test)]
#[path = "sqlite_byte_guard_controls.rs"]
mod byte_guard_controls;

#[derive(Debug, Clone)]
pub struct BuildIdentity {
    pub version: String,
    pub source_id: String,
    pub compile_options: Vec<String>,
}
impl BuildIdentity {
    /// The verified engine identity. Functional compile options are reported
    /// in their observed order; toolchain provenance (the C compiler) is
    /// reported beside them and is not part of the behavioural identity.
    pub fn as_json(&self) -> Value {
        let (provenance, functional) = split_options(&self.compile_options, &provenance_names());
        json!({"sqlite_version":self.version, "sqlite_source_id":self.source_id,
            "sqlite_compile_options":functional, "sqlite_provenance_options":provenance})
    }
}

fn policy() -> Result<Value, Error> {
    serde_json::from_str(include_str!("../../../contracts/sqlite-build.json"))
        .map_err(|_| Error("UNVERIFIED_SQLITE_BUILD"))
}

fn provenance_names() -> Vec<String> {
    policy()
        .ok()
        .and_then(|policy| serde_json::from_value(policy["sqlite_provenance_options"].clone()).ok())
        .unwrap_or_default()
}

fn option_name(option: &str) -> &str {
    option.split_once('=').map_or(option, |(name, _)| name)
}

/// Partition observed options into toolchain provenance and functional ones.
fn split_options<'a>(options: &'a [String], provenance: &[String]) -> (Vec<&'a str>, Vec<&'a str>) {
    options
        .iter()
        .map(String::as_str)
        .partition(|option| provenance.iter().any(|name| name == option_name(option)))
}

pub(crate) fn error(error: rusqlite::Error) -> Error {
    if matches!(error, rusqlite::Error::QueryReturnedNoRows) {
        return Error("CORRUPT_STORE");
    }
    match error.sqlite_error_code() {
        Some(rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked) => {
            Error("WORKSPACE_BUSY")
        }
        Some(
            rusqlite::ErrorCode::DiskFull
            | rusqlite::ErrorCode::TooBig
            | rusqlite::ErrorCode::OutOfMemory,
        ) => Error("RESOURCE_LIMIT"),
        Some(rusqlite::ErrorCode::DatabaseCorrupt | rusqlite::ErrorCode::NotADatabase) => {
            Error("CORRUPT_STORE")
        }
        _ => Error("STORAGE_IO"),
    }
}

pub fn preflight() -> Result<BuildIdentity, Error> {
    // Declared before the connection so its drop is included in test attribution.
    #[cfg(test)]
    let _span = build_diagnostics::start_preflight();
    let connection = Connection::open_in_memory().map_err(error)?;
    #[cfg(test)]
    build_diagnostics::connection_opened();
    observe_build(&connection)
}

/// Report a freshly observed, pinned build on an already-open native connection.
/// Initial WAL admission still uses the standalone preflight above.
pub(crate) fn preflight_connection(connection: &Connection) -> Result<BuildIdentity, Error> {
    #[cfg(test)]
    let _span = build_diagnostics::start_preflight();
    observe_build(connection)
}

fn observe_build(connection: &Connection) -> Result<BuildIdentity, Error> {
    let (version, source_id) = connection
        .query_row("SELECT sqlite_version(),sqlite_source_id()", [], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })
        .map_err(error)?;
    let compile_options = connection
        .prepare("PRAGMA compile_options")
        .map_err(error)?
        .query_map([], |row| row.get(0))
        .map_err(error)?
        .collect::<Result<Vec<String>, _>>()
        .map_err(error)?;
    let observed = BuildIdentity {
        version,
        source_id,
        compile_options,
    };
    #[cfg(test)]
    build_diagnostics::observed();
    verify_build(&observed)?;
    #[cfg(test)]
    build_diagnostics::verified();
    Ok(observed)
}

/// Admit only the pinned SQLite version, source and exact functional compile
/// options. A provenance option (the C compiler that built the pinned source)
/// must be reported exactly once with a value, but any toolchain is admitted:
/// it records how the bytes were built, not what they do.
pub fn verify_build(observed: &BuildIdentity) -> Result<(), Error> {
    let policy = policy()?;
    let provenance: Vec<String> =
        serde_json::from_value(policy["sqlite_provenance_options"].clone())
            .map_err(|_| Error("UNVERIFIED_SQLITE_BUILD"))?;
    let (reported, functional) = split_options(&observed.compile_options, &provenance);
    let pinned = policy["sqlite_compile_options"]
        .as_array()
        .ok_or(Error("UNVERIFIED_SQLITE_BUILD"))?;
    let each_reported_once = provenance.iter().all(|name| {
        let mut values = reported.iter().filter(|option| option_name(option) == name);
        matches!((values.next(), values.next()), (Some(option), None)
            if option.len() > name.len() + 1)
    });
    if observed.version != policy["sqlite_version"]
        || observed.source_id != policy["sqlite_source_id"]
        || pinned.iter().any(|option| {
            option
                .as_str()
                .is_none_or(|option| provenance.iter().any(|name| name == option_name(option)))
        })
        || json!(functional) != Value::Array(pinned.clone())
        || !each_reported_once
    {
        return Err(Error("UNVERIFIED_SQLITE_BUILD"));
    }
    Ok(())
}

pub(crate) fn settings(connection: &Connection) -> Result<Value, Error> {
    let journal: String = connection
        .pragma_query_value(None, "journal_mode", |row| row.get(0))
        .map_err(error)?;
    let synchronous: i64 = connection
        .pragma_query_value(None, "synchronous", |row| row.get(0))
        .map_err(error)?;
    let foreign_keys: i64 = connection
        .pragma_query_value(None, "foreign_keys", |row| row.get(0))
        .map_err(error)?;
    let busy: i64 = connection
        .pragma_query_value(None, "busy_timeout", |row| row.get(0))
        .map_err(error)?;
    Ok(
        json!({"journal_mode":journal,"synchronous":synchronous,"foreign_keys":foreign_keys,"busy_timeout_ms":busy,
        "defensive":connection.db_config(DbConfig::SQLITE_DBCONFIG_DEFENSIVE).map_err(error)?,
        "trusted_schema":connection.db_config(DbConfig::SQLITE_DBCONFIG_TRUSTED_SCHEMA).map_err(error)?}),
    )
}

fn defensive(connection: &Connection, profile: &OperationalProfile) -> Result<(), Error> {
    for (config, expected) in [
        (DbConfig::SQLITE_DBCONFIG_DEFENSIVE, true),
        (DbConfig::SQLITE_DBCONFIG_TRUSTED_SCHEMA, false),
        (DbConfig::SQLITE_DBCONFIG_ENABLE_FKEY, true),
        (DbConfig::SQLITE_DBCONFIG_ENABLE_TRIGGER, false),
        (DbConfig::SQLITE_DBCONFIG_ENABLE_VIEW, false),
        (DbConfig::SQLITE_DBCONFIG_ENABLE_ATTACH_CREATE, false),
        (DbConfig::SQLITE_DBCONFIG_ENABLE_ATTACH_WRITE, false),
    ] {
        if connection.set_db_config(config, expected).map_err(error)? != expected
            || connection.db_config(config).map_err(error)? != expected
        {
            return Err(Error("UNSUPPORTED_SECURE_INSPECTION"));
        }
    }
    connection.load_extension_disable().map_err(error)?;
    connection.busy_timeout(Duration::ZERO).map_err(error)?;
    for (which, bound) in [
        (Limit::SQLITE_LIMIT_LENGTH, profile.limits.bytes),
        (
            Limit::SQLITE_LIMIT_SQL_LENGTH,
            profile.limit("metadata_batch_bytes")?,
        ),
        (Limit::SQLITE_LIMIT_ATTACHED, 0),
    ] {
        let bound = i32::try_from(bound).map_err(|_| Error("UNSUPPORTED_PROFILE"))?;
        connection.set_limit(which, bound).map_err(error)?;
        if connection.limit(which).map_err(error)? != bound {
            return Err(Error("UNSUPPORTED_PROFILE"));
        }
    }
    Ok(())
}

/// Only for a fresh protected backup stage, never an authoritative workspace.
pub(crate) fn backup_destination(
    path: &Path,
    profile: &OperationalProfile,
) -> Result<Connection, Error> {
    preflight()?;
    let c = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_WRITE
            | OpenFlags::SQLITE_OPEN_NO_MUTEX
            | OpenFlags::SQLITE_OPEN_NOFOLLOW,
    )
    .map_err(error)?;
    defensive(&c, profile)?;
    c.pragma_update(None, "synchronous", "FULL")
        .map_err(error)?;
    Ok(c)
}

/// Sealed inactive copies use immutable VFS reads: they never acquire SQLite
/// POSIX locks or create WAL/SHM sidecars. Normal workspaces cannot select this.
pub(crate) fn inactive(path: &Path, profile: &OperationalProfile) -> Result<Connection, Error> {
    use std::os::unix::ffi::OsStrExt;
    preflight()?;
    let mut uri = String::from("file:");
    for byte in path.as_os_str().as_bytes() {
        if byte.is_ascii_alphanumeric() || b"/-_.~".contains(byte) {
            uri.push(char::from(*byte));
        } else {
            use std::fmt::Write;
            write!(&mut uri, "%{byte:02X}").map_err(|_| Error("STORAGE_IO"))?;
        }
    }
    uri.push_str("?immutable=1");
    let c = Connection::open_with_flags(
        uri,
        OpenFlags::SQLITE_OPEN_READ_ONLY
            | OpenFlags::SQLITE_OPEN_URI
            | OpenFlags::SQLITE_OPEN_NO_MUTEX
            | OpenFlags::SQLITE_OPEN_NOFOLLOW,
    )
    .map_err(error)?;
    defensive(&c, profile)?;
    c.pragma_update(None, "query_only", true).map_err(error)?;
    Ok(c)
}

/// Private, disposable validation index; never opens an authoritative catalogue.
pub(crate) fn expansion_scratch(profile: &OperationalProfile) -> Result<Connection, Error> {
    preflight()?;
    let connection = Connection::open_in_memory().map_err(error)?;
    defensive(&connection, profile)?;
    let page_size = 4096usize;
    // Conservative database-page ceiling only. The unused half is headroom,
    // NOT an established bound on journals, total temporary I/O or process heap.
    let pages = profile.limit("staging_bytes")? / (2 * page_size);
    let cache = profile.limit("parser_memory_bytes")?.min(1024 * 1024) / 1024;
    if pages == 0 || cache == 0 {
        return Err(Error("RESOURCE_LIMIT"));
    }
    connection.execute_batch(&format!(
        "PRAGMA temp_store=FILE; PRAGMA temp.page_size={page_size}; PRAGMA temp.cache_size=-{cache}; PRAGMA temp.max_page_count={pages};"
    )).map_err(error)?;
    let storage: i64 = connection
        .pragma_query_value(None, "temp_store", |r| r.get(0))
        .map_err(error)?;
    if storage != 1 {
        return Err(Error("UNSUPPORTED_STORE_SETTINGS"));
    }
    Ok(connection)
}

pub(crate) fn connect(
    path: &Path,
    profile: &OperationalProfile,
    writer: bool,
    initialize: bool,
) -> Result<Connection, Error> {
    // Admission verifies the actual linked engine before opening/configuration.
    // Writer initialization may enable WAL; this is a persistent setup effect,
    // not read-only validation. Read handles use query_only and never enable it.
    preflight()?;
    let mode = if writer {
        OpenFlags::SQLITE_OPEN_READ_WRITE
    } else {
        OpenFlags::SQLITE_OPEN_READ_ONLY
    };
    let connection = Connection::open_with_flags(
        path,
        mode | OpenFlags::SQLITE_OPEN_NO_MUTEX | OpenFlags::SQLITE_OPEN_NOFOLLOW,
    )
    .map_err(error)?;
    defensive(&connection, profile)?;
    if writer {
        connection
            .pragma_update(None, "synchronous", "FULL")
            .map_err(error)?;
        if initialize {
            connection
                .pragma_update(None, "journal_mode", "WAL")
                .map_err(error)?;
        }
        let pages = profile.limit("wal_growth_bytes")? / 4096 / 2;
        if pages == 0 {
            return Err(Error("UNSUPPORTED_PROFILE"));
        }
        connection
            .pragma_update(
                None,
                "wal_autocheckpoint",
                i64::try_from(pages).map_err(|_| Error("UNSUPPORTED_PROFILE"))?,
            )
            .map_err(error)?;
        connection
            .pragma_update(
                None,
                "journal_size_limit",
                i64::try_from(profile.limit("wal_growth_bytes")?)
                    .map_err(|_| Error("UNSUPPORTED_PROFILE"))?,
            )
            .map_err(error)?;
    } else {
        connection
            .pragma_update(None, "query_only", true)
            .map_err(error)?;
    }
    let mode: String = connection
        .pragma_query_value(None, "journal_mode", |row| row.get(0))
        .map_err(error)?;
    let synchronous: i64 = connection
        .pragma_query_value(None, "synchronous", |row| row.get(0))
        .map_err(error)?;
    if mode != "wal" || (writer && synchronous != 2) {
        return Err(Error("UNSUPPORTED_STORE_SETTINGS"));
    }
    Ok(connection)
}

type SchemaRow = (String, String, String, Option<String>);

fn signature(connection: &Connection) -> Result<Vec<SchemaRow>, Error> {
    let mut statement=connection.prepare("SELECT type,name,tbl_name,sql,length(CAST(type AS BLOB))+length(CAST(name AS BLOB))+length(CAST(tbl_name AS BLOB))+coalesce(length(CAST(sql AS BLOB)),0) FROM sqlite_schema ORDER BY name LIMIT 129").map_err(error)?;
    let mut query = statement.query([]).map_err(error)?;
    let mut rows = Vec::new();
    let mut bytes = 0usize;
    while let Some(row) = query.next().map_err(error)? {
        let size: i64 = row.get(4).map_err(error)?;
        bytes = bytes
            .checked_add(usize::try_from(size).map_err(|_| Error("RESOURCE_LIMIT"))?)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        if bytes > 262144 || rows.len() == 128 {
            return Err(Error("RESOURCE_LIMIT"));
        }
        rows.push((
            row.get(0).map_err(error)?,
            row.get(1).map_err(error)?,
            row.get(2).map_err(error)?,
            row.get(3).map_err(error)?,
        ));
    }
    if rows.len() > 128 {
        return Err(Error("RESOURCE_LIMIT"));
    }
    Ok(rows)
}

fn catalogue_digest(connection: &Connection) -> Result<String, Error> {
    let mut hash = flow_model::identity::BlobHasher::default();
    hash.update(b"rustflow-sqlite-catalogue\0\x00\x01")?;
    let rows = signature(connection)?;
    hash.update(&(rows.len() as u64).to_be_bytes())?;
    let mut tokens_left = 32768usize;
    for (kind, name, table, sql) in rows {
        for field in [&kind, &name, &table] {
            hash.update(&(field.len() as u64).to_be_bytes())?;
            hash.update(field.as_bytes())?;
        }
        if let Some(sql) = sql {
            hash.update(&[1])?;
            let tokens = crate::ddl::tokens(&sql, tokens_left, 262144)?;
            tokens_left -= tokens.len();
            hash.update(&(tokens.len() as u64).to_be_bytes())?;
            for token in tokens {
                hash.update(&(token.len() as u64).to_be_bytes())?;
                hash.update(token.as_bytes())?;
            }
        } else {
            hash.update(&[0])?;
        }
    }
    Ok(hash.finish().0)
}
pub fn physical_schema_digest() -> Result<String, Error> {
    let expected = Connection::open_in_memory().map_err(error)?;
    expected.execute_batch(SCHEMA).map_err(error)?;
    catalogue_digest(&expected)
}
pub fn ddl_source_digest() -> String {
    flow_model::identity::blob_digest(SCHEMA.as_bytes())
}

pub(crate) fn validate_schema(connection: &Connection) -> Result<(), Error> {
    let expected = Connection::open_in_memory().map_err(error)?;
    expected.execute_batch(SCHEMA).map_err(error)?;
    if catalogue_digest(connection)? != catalogue_digest(&expected)? {
        return Err(Error("UNSUPPORTED_STORE_SCHEMA"));
    }
    let digest: String = connection.query_row("SELECT schema_digest FROM schema_info WHERE singleton=1 AND schema_major=1 AND selected_store='SQLITE_WAL'", [], |row| row.get(0)).map_err(error)?;
    if digest != catalogue_digest(&expected)? {
        return Err(Error("UNSUPPORTED_STORE_SCHEMA"));
    }
    Ok(())
}

#[cfg(test)]
mod catalogue_tests {
    use super::*;
    #[test]
    fn actual_catalogue_signature_retains_constraints_fk_collation_indexes_and_options() {
        let ddl = "CREATE TABLE parent(id INTEGER PRIMARY KEY) STRICT; CREATE TABLE child(id INTEGER PRIMARY KEY,parent_id INTEGER REFERENCES parent(id) DEFERRABLE INITIALLY DEFERRED,name TEXT COLLATE BINARY CHECK(length(name)>0)) STRICT; CREATE INDEX child_name ON child(lower(name)) WHERE id>0;";
        let signature = |source: &str| {
            let db = Connection::open_in_memory().unwrap();
            db.execute_batch(source).unwrap();
            catalogue_digest(&db).unwrap()
        };
        let expected = signature(ddl);
        assert_eq!(
            expected,
            signature(&ddl.replace("CREATE TABLE", "CREATE /* source */ TABLE"))
        );
        for changed in [
            ddl.replace("length(name)>0", "length(name)>1"),
            ddl.replace(
                "DEFERRABLE INITIALLY DEFERRED",
                "NOT DEFERRABLE INITIALLY IMMEDIATE",
            ),
            ddl.replace("COLLATE BINARY", "COLLATE NOCASE"),
            ddl.replace("CREATE INDEX", "CREATE UNIQUE INDEX"),
            ddl.replace("lower(name)", "upper(name)"),
            ddl.replace("WHERE id>0", "WHERE id>=0"),
            ddl.replace(" STRICT", ""),
        ] {
            assert_ne!(expected, signature(&changed));
        }
    }
}
