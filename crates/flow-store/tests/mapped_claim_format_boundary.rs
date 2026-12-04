//! Cross-format refusal on actual persisted mapped fixtures.
#![cfg(target_os = "linux")]

use flow_store::native_task::{CommandError, SqliteTaskStore};
use std::path::PathBuf;

#[test]
#[cfg(any(
    not(feature = "sqlite-mapped-claim-candidate"),
    feature = "sqlite-mapped-result-candidate"
))]
#[ignore = "requires an actual persisted format-74 fixture"]
fn other_formats_refuse_actual_format_74() {
    refuses("RF_MAPPED_ORIGIN_CLAIM_DATABASE", 74);
}

#[test]
#[cfg(not(feature = "sqlite-mapped-result-candidate"))]
#[ignore = "requires an actual persisted terminal format-75 fixture"]
fn earlier_formats_refuse_actual_format_75() {
    refuses("RF_MAPPED_RESULT_DATABASE", 75);
}

fn refuses(path_var: &str, expected: i32) {
    let path = PathBuf::from(std::env::var_os(path_var).unwrap());
    let raw =
        rusqlite::Connection::open_with_flags(&path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .unwrap();
    let version = || {
        raw.pragma_query_value(None, "user_version", |r| r.get::<_, i32>(0))
            .unwrap()
    };
    assert_eq!(version(), expected);
    assert!(matches!(
        SqliteTaskStore::open(&path),
        Err(CommandError::Format)
    ));
    assert!(matches!(
        SqliteTaskStore::open_read_only(&path),
        Err(CommandError::Format)
    ));
    assert_eq!(version(), expected);
}
