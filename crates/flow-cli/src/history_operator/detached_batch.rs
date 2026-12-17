//! Read one exact native outcome batch without an active enrollment.
use super::{read_private_config, trusted_parents, valid_key, validate_private_database};
use flow_model::{Error, native_history::ObjectPin};
use flow_store::{native_history::HistoryArchive, native_task::SqliteTaskStore};
use serde_json::{Value, json};
use std::{ffi::OsString, path::Path};

const SELECTION: Error = Error("INVALID_HISTORY_BATCH_SELECTION");
const UNAVAILABLE: Error = Error("HISTORY_BATCH_UNAVAILABLE");

pub(super) fn inspect(args: &[OsString]) -> Result<Value, Error> {
    let [archive, ack_pin, options @ ..] = args else {
        return Err(SELECTION);
    };
    let (inactive_db, options) = match options {
        [flag, db, rest @ ..] if flag == "--inactive-db" => (Some(Path::new(db)), rest),
        _ => (None, options),
    };
    let run = match options {
        [] => None,
        [flag, run] if flag == "--run" => {
            Some(run.to_str().filter(|run| valid_key(run)).ok_or(SELECTION)?)
        }
        _ => return Err(SELECTION),
    };
    let uid = rustix::process::geteuid().as_raw();
    let pin: ObjectPin = read_private_config(Path::new(ack_pin), uid, 1024)
        .map_err(|_| Error("INVALID_HISTORY_ACK_PIN"))?;
    let archive = Path::new(archive);
    trusted_parents(archive, uid).map_err(|_| UNAVAILABLE)?;
    let (manifest, mut events) = HistoryArchive::open(archive)
        .and_then(|archive| archive.read_pinned_batch(&pin))
        .map_err(|_| UNAVAILABLE)?;
    let ack_evidence = if let Some(db) = inactive_db {
        validate_private_database(db, uid).map_err(|_| UNAVAILABLE)?;
        let batch = SqliteTaskStore::open_read_only(db)
            .and_then(|store| store.read_inactive_history_ack(&manifest.batch_id))
            .map_err(|_| UNAVAILABLE)?;
        if batch.manifest.as_ref() != Some(&pin)
            || !manifest.matches(&batch)
            || batch.events != events
        {
            return Err(UNAVAILABLE);
        }
        "inactive_sqlite_ack_and_caller_retained_manifest_pin"
    } else {
        "caller_retained_manifest_pin"
    };
    let batch_member_count = events.len();
    if let Some(run) = run {
        events.retain(|event| event.invocation.run == run);
    }
    Ok(json!({
        "format": "rustflow.history-batch-inspection/1",
        "status": if events.is_empty() { "no_match" } else { "verified" },
        "ack_evidence": ack_evidence,
        "batch_id": manifest.batch_id,
        "namespace": manifest.namespace,
        "reserved_incarnation": manifest.reserved_incarnation,
        "batch_member_count": batch_member_count,
        "manifest": pin,
        "parquet": manifest.parquet,
        "run": run,
        "events": events,
    }))
}
