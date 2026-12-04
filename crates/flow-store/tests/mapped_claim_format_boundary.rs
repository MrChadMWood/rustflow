//! Earlier SQLite formats cannot attach an actual format-74 fixture.
#![cfg(all(target_os = "linux", not(feature = "sqlite-mapped-claim-candidate")))]

use flow_store::native_task::{CommandError, SqliteTaskStore};
use std::path::PathBuf;

#[test]
#[ignore = "requires an actual persisted format-74 fixture"]
fn other_formats_refuse_actual_format_74() {
    let path = PathBuf::from(std::env::var_os("RF_MAPPED_ORIGIN_CLAIM_DATABASE").unwrap());
    let raw =
        rusqlite::Connection::open_with_flags(&path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .unwrap();
    let version = || {
        raw.pragma_query_value(None, "user_version", |r| r.get::<_, i32>(0))
            .unwrap()
    };
    assert_eq!(version(), 74);
    assert!(matches!(
        SqliteTaskStore::open(&path),
        Err(CommandError::Format)
    ));
    assert!(matches!(
        SqliteTaskStore::open_read_only(&path),
        Err(CommandError::Format)
    ));
    assert_eq!(version(), 74);
}
