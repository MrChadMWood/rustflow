//! Isolated Linux physical-I/O controls, not a supported-profile scale claim.
use super::*;
use serde_json::json;
use std::{cell::Cell, collections::BTreeMap, os::unix::fs::MetadataExt, process::Command};

thread_local! {
    static LAST_SQLITE_ERROR: Cell<Option<rusqlite::ErrorCode>> = const { Cell::new(None) };
}

pub(super) fn observe_db_error(error: &rusqlite::Error) {
    LAST_SQLITE_ERROR.set(error.sqlite_error_code());
}

fn temp_files() -> BTreeMap<(u64, u64), u64> {
    let mut files = BTreeMap::new();
    for entry in std::fs::read_dir("/proc/self/fd").unwrap() {
        let path = entry.unwrap().path();
        let Ok(name) = std::fs::read_link(&path) else {
            continue;
        };
        if !name.to_string_lossy().contains("etilqs_") {
            continue;
        }
        assert!(
            name.to_string_lossy().ends_with(" (deleted)"),
            "SQLite owns an unlinked temporary inode, not a retained named file: {name:?}"
        );
        let metadata = std::fs::metadata(path).unwrap();
        files.insert((metadata.dev(), metadata.ino()), metadata.len());
    }
    files
}

fn row(key: &str) -> Value {
    json!({"key":key,"inputs":{"value":{"tag":"text","value":"x".repeat(8192)}}})
}

fn diagnostic_draft() -> KeyedRowsDraft {
    let profile = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    let mut draft = KeyedRowsDraft::new(&profile, &["value".into()]).unwrap();
    // Only test-local logical/work headroom changes. Keep the actual 1MiB TEMP
    // cache, 4096-byte pages, query limits and engine/defensive settings intact.
    // This is deliberately not an admitted or promoted profile.
    draft.max_map_bytes = 4 * 1024 * 1024;
    draft.budget.left.store(100_000_000, Ordering::Relaxed);
    draft
}

fn persisted_rows(draft: &KeyedRowsDraft) -> Vec<(i64, Vec<u8>, Vec<u8>)> {
    let mut statement = draft
        .connection
        .prepare("SELECT ordinal,key,row FROM keyed_rows ORDER BY ordinal")
        .unwrap();
    statement
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

fn run_isolated(test: &str, mode: &str) -> bool {
    const CHILD: &str = "RUSTFLOW_EXPANSION_SPILL_CHILD";
    if std::env::var(CHILD).as_deref() == Ok(mode) {
        return false;
    }
    let output = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", test, "--nocapture"])
        .env(CHILD, mode)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "isolated {mode}:\n{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed; 0 failed"));
    eprintln!("{}", String::from_utf8_lossy(&output.stderr));
    true
}

#[test]
fn physical_spill_then_late_duplicate_rolls_back_and_closes_owned_temp_files() {
    if run_isolated(
        "expansion_spool::spill_tests::physical_spill_then_late_duplicate_rolls_back_and_closes_owned_temp_files",
        "duplicate",
    ) {
        return;
    }
    assert!(
        temp_files().is_empty(),
        "child starts without SQLite temp files"
    );
    let mut draft = diagnostic_draft();
    for ordinal in 0..180 {
        draft
            .append_page(&[row(&format!("prior-{ordinal}"))])
            .unwrap();
    }
    let files = temp_files();
    assert!(
        files.values().any(|bytes| *bytes > 1024 * 1024),
        "real temp-file growth exceeds cache: {files:?}"
    );
    let before = persisted_rows(&draft);
    let mut page: Vec<_> = (0..6).map(|n| row(&format!("failed-{n}"))).collect();
    page.push(row("prior-0"));
    assert_eq!(
        draft.append_page(&page),
        Err(Error("DUPLICATE_EXPANSION_KEY"))
    );
    assert!(draft.connection.is_autocommit());
    assert!(!draft.budget.transaction_control.load(Ordering::Relaxed));
    assert_eq!(draft.accepted_rows(), 180);
    assert_eq!(persisted_rows(&draft), before);
    assert_eq!(
        draft.finish().err().map(|e| e.0),
        Some("INVALID_EXPANSION_DRAFT")
    );
    assert!(
        temp_files().is_empty(),
        "consuming poisoned draft closes its temp descriptors"
    );
    eprintln!(
        "PHYSICAL_SPILL_DUPLICATE prior_rows=180 temp_files={files:?} rollback=exact closed=true"
    );
}

#[test]
fn physical_page_cap_refuses_sqlite_growth_after_spill_without_losing_prior_pages() {
    if run_isolated(
        "expansion_spool::spill_tests::physical_page_cap_refuses_sqlite_growth_after_spill_without_losing_prior_pages",
        "page-cap",
    ) {
        return;
    }
    assert!(temp_files().is_empty());
    let mut draft = diagnostic_draft();
    // A smaller test-only SQLite ceiling reaches SQLITE_FULL after real spill,
    // before logical map/staging/query/work limits. Production settings stay.
    draft
        .connection
        .execute_batch("PRAGMA temp.max_page_count=384;")
        .unwrap();
    let mut successful = 0;
    let mut before = Vec::new();
    let mut spilled = false;
    for ordinal in 0..300 {
        before = persisted_rows(&draft);
        spilled |= temp_files().values().any(|bytes| *bytes > 1024 * 1024);
        match draft.append_page(&[row(&format!("row-{ordinal}"))]) {
            Ok(()) => successful += 1,
            Err(error) => {
                assert_eq!(error, Error("RESOURCE_LIMIT"));
                assert_eq!(
                    LAST_SQLITE_ERROR.get(),
                    Some(rusqlite::ErrorCode::DiskFull),
                    "must reach SQLITE_FULL, not logical/work/deadline refusal"
                );
                break;
            }
        }
    }
    assert!(spilled, "actual file grew beyond cache before refusal");
    assert!(successful > 0 && successful < 300);
    assert!(draft.poisoned);
    assert_eq!(draft.accepted_rows(), successful);
    assert!(draft.connection.is_autocommit());
    assert_eq!(persisted_rows(&draft), before);
    let pages: i64 = draft
        .connection
        .query_row("PRAGMA temp.page_count", [], |r| r.get(0))
        .unwrap();
    assert!(pages <= 384);
    let files = temp_files();
    assert!(draft.budget.left.load(Ordering::Relaxed) > 1_000_000);
    assert!(draft.bytes < draft.max_map_bytes && draft.bytes < draft.max_bytes);
    assert_eq!(
        draft.finish().err().map(|e| e.0),
        Some("INVALID_EXPANSION_DRAFT")
    );
    assert!(temp_files().is_empty());
    eprintln!(
        "PHYSICAL_PAGE_CAP sqlite=SQLITE_FULL prior_rows={successful} pages={pages} cap=384 temp_files={files:?} rollback=exact closed=true"
    );
}
