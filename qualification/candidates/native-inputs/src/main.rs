//! LF-T002 compatibility probe, not an operational workspace or WAL qualifier.
#![forbid(unsafe_code)]

use rusqlite::Connection;
use serde_json::json;
use sha2::{Digest, Sha256};
use unicode_normalization::UnicodeNormalization;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let db = Connection::open_in_memory()?;
    let (version, source): (String, String) =
        db.query_row("SELECT sqlite_version(), sqlite_source_id()", [], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })?;
    let options: Vec<String> = db
        .prepare("PRAGMA compile_options")?
        .query_map([], |row| row.get(0))?
        .collect::<Result<_, _>>()?;
    let digest: String = Sha256::digest(b"abc")
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    assert_eq!(
        digest,
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    );
    assert_eq!("e\u{301}".nfc().collect::<String>(), "é");
    println!(
        "{}",
        serde_json::to_string_pretty(&json!({
            "scope": "LF-T002_CANDIDATE_ONLY", "sqlite_version": version,
            "sqlite_source_id": source, "sqlite_compile_options": options,
            "sqlite_wal_qualification": "NOT_RUN", "sha256_abc": digest,
            "unicode_version": unicode_normalization::UNICODE_VERSION,
            "serde_json_roundtrip": serde_json::from_str::<serde_json::Value>("{\"tag\":\"null\"}")?,
        }))?
    );
    Ok(())
}
