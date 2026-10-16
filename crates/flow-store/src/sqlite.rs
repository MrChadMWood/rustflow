//! Exact linked-engine preflight precedes any operational WAL open or enable.
use flow_model::{Error, profile::OperationalProfile};
use rusqlite::{Connection, OpenFlags, config::DbConfig, limits::Limit};
use serde_json::{Value, json};
use std::{path::Path, time::Duration};

pub const SCHEMA: &str = include_str!("schema.sql");

#[derive(Debug, Clone)]
pub struct BuildIdentity {
    pub version: String,
    pub source_id: String,
    pub compile_options: Vec<String>,
}
impl BuildIdentity {
    pub fn as_json(&self) -> Value {
        json!({"sqlite_version":self.version, "sqlite_source_id":self.source_id, "sqlite_compile_options":self.compile_options})
    }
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
    let connection = Connection::open_in_memory().map_err(error)?;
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
    verify_build(&observed)?;
    Ok(observed)
}

pub fn verify_build(observed: &BuildIdentity) -> Result<(), Error> {
    let policy: Value = serde_json::from_str(include_str!("../../../contracts/sqlite-build.json"))
        .map_err(|_| Error("UNVERIFIED_SQLITE_BUILD"))?;
    if observed.version != policy["sqlite_version"]
        || observed.source_id != policy["sqlite_source_id"]
        || json!(observed.compile_options) != policy["sqlite_compile_options"]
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

pub(crate) fn connect(
    path: &Path,
    profile: &OperationalProfile,
    writer: bool,
    initialize: bool,
) -> Result<Connection, Error> {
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
    let rows = connection
        .prepare("SELECT type,name,tbl_name,sql FROM sqlite_schema ORDER BY name LIMIT 129")
        .map_err(error)?
        .query_map([], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
        })
        .map_err(error)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(error)?;
    if rows.len() > 128 {
        return Err(Error("RESOURCE_LIMIT"));
    }
    Ok(rows)
}

pub(crate) fn validate_schema(connection: &Connection) -> Result<(), Error> {
    let expected = Connection::open_in_memory().map_err(error)?;
    expected.execute_batch(SCHEMA).map_err(error)?;
    if signature(connection)? != signature(&expected)? {
        return Err(Error("UNSUPPORTED_STORE_SCHEMA"));
    }
    let digest: String = connection.query_row("SELECT schema_digest FROM schema_info WHERE singleton=1 AND schema_major=1 AND selected_store='SQLITE_WAL'", [], |row| row.get(0)).map_err(error)?;
    if digest != flow_model::identity::blob_digest(SCHEMA.as_bytes()) {
        return Err(Error("UNSUPPORTED_STORE_SCHEMA"));
    }
    Ok(())
}
