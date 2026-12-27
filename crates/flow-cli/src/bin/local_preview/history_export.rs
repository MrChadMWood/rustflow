//! History export of an execution-engine deployment (`rflow history
//! export-engine`, the `history.export` maintenance job): accepted outcomes
//! as Parquet batches with their manifests ([`HistoryArchive`]), then the
//! manifests of finished runs ([`flow_store_api::history`]), one file per
//! batch, each acknowledged in the store once in place.
//!
//! ```text
//! DIR/batch-<hex>.json, DIR/outcomes-<hex>.parquet   outcome batches
//! DIR/runs-<hex>.json                                rustflow.history-runs/1
//! DIR/automation-evaluations-<name>-<chunk>.json      rustflow.history-automation-evaluations/1
//! ```
//!
//! The `automation_evaluations` dataset (AU-08): each automation's
//! evaluation rows in chunks of [`EVALUATION_CHUNK`] by evaluation number,
//! chunk `k` holding evaluations `k * EVALUATION_CHUNK + 1` through `(k +
//! 1) * EVALUATION_CHUNK`. A chunk is written once full, so its bytes never
//! change (evaluation rows are append-only); a partial chunk waits. The
//! store records no per-evaluation export, so while a history destination
//! is declared `retention.automation` removes no evaluation, and every
//! export writes (or finds in place) every full chunk.
//!
//! The archive is a directory or an S3 bucket and prefix
//! ([`super::destination`]) holding the same names as keys. An object is
//! placed with a conditional write that never replaces one, and an object
//! already there must hold the same bytes, as a file must.
//!
//! A run batch file is rendered from the members' rows, which no longer
//! change once a run is finished, and is written to a temporary name,
//! synced and linked into place without replacing anything; a file already
//! in place must hold the same bytes. A stop between the write and the
//! acknowledgement leaves the batch open: the next export resumes it and
//! renders the same bytes, which it finds already in place.
//!
//! `inspect` of a removed run reads the one file or object its tombstone's
//! batch names, checked against the batch's acknowledged pin
//! ([`archived_run`]).

use super::destination::{self, Batches, Failure, Target};
use flow_model::Error;
use flow_model::identity::blob_digest;
use flow_store::native_history::{
    EngineOutbox, ExportError, HistoryArchive, export_next_objects, is_diverged,
};
use flow_store_api::history::{
    self, HistoryRunsPin, MAX_RUNS_BATCH, RunManifest, RunsBatch, runs_counts,
};
use flow_store_api::read::{self, Sessions};
use flow_store_api::{Intent, StoreError};
use serde_json::{Value, json};
use std::fs;
use std::io::Write;
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
use std::path::Path;

/// Evaluations per `automation_evaluations` chunk.
pub(crate) const EVALUATION_CHUNK: i64 = 1024;
const EVALUATIONS_SCHEMA: &str = "rustflow.history-automation-evaluations/1";

/// Test hook: `after-write` exits with status 86 once a run batch's file is
/// in place, before its acknowledgement.
pub(crate) const CRASH_ENV: &str = "RUSTFLOW_HISTORY_CRASH";
/// The schema of a run batch file.
pub(crate) const RUNS_SCHEMA: &str = "rustflow.history-runs/1";
/// Most batches of each series one export writes before it returns.
const MAX_BATCHES: usize = 1024;
/// Largest run batch file `inspect` reads.
const MAX_RUNS_FILE: u64 = 64 << 20;

const FAILED: Error = Error("HISTORY_EXPORT_FAILED");
const ARCHIVE: Error = Error("HISTORY_ARCHIVE_FAILED");
const DIVERGED: Error = Error("HISTORY_BATCH_DIVERGED");
const MISSING: Error = Error("HISTORY_BATCH_UNAVAILABLE");
/// The archive could not be opened or reached (an S3 destination's
/// endpoint or credentials).
pub(crate) const UNREACHABLE: Error = Error("HISTORY_DESTINATION_UNAVAILABLE");

fn store_error(error: StoreError) -> Error {
    match error {
        StoreError::Format { .. } => Error("ENGINE_STORE_FORMAT"),
        _ => FAILED,
    }
}

fn sync_dir(path: &Path) -> Result<(), Error> {
    fs::File::open(path)
        .and_then(|dir| dir.sync_all())
        .map_err(|_| ARCHIVE)
}

/// The archive directory, created owner-private when absent; its parent
/// must exist.
fn directory(path: &Path) -> Result<(), Error> {
    if !path.is_absolute() {
        return Err(Error("INVALID_ARGUMENTS"));
    }
    match fs::DirBuilder::new().mode(0o700).create(path) {
        Ok(()) => sync_dir(path.parent().unwrap_or(Path::new("/"))),
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists && path.is_dir() => Ok(()),
        Err(_) => Err(ARCHIVE),
    }
}

/// Place `bytes` at `path` once: write a synced temporary file and link it
/// into place, never replacing a file. A file already there must hold the
/// same bytes.
fn place(path: &Path, bytes: &[u8]) -> Result<(), Error> {
    let same = |path: &Path| {
        fs::read(path).map_err(|_| ARCHIVE).and_then(|existing| {
            if existing == bytes {
                Ok(())
            } else {
                Err(DIVERGED)
            }
        })
    };
    if path.exists() {
        return same(path);
    }
    let parent = path.parent().ok_or(ARCHIVE)?;
    let temporary = parent.join(format!(
        ".{}.{}.tmp",
        path.file_name().and_then(|n| n.to_str()).ok_or(ARCHIVE)?,
        std::process::id()
    ));
    let _ = fs::remove_file(&temporary);
    let written = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&temporary)
        .and_then(|mut file| {
            file.write_all(bytes)?;
            file.sync_all()
        });
    let linked = written.and_then(|()| fs::hard_link(&temporary, path));
    let _ = fs::remove_file(&temporary);
    match linked {
        Ok(()) => sync_dir(parent),
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => same(path),
        Err(_) => Err(ARCHIVE),
    }
}

fn crash_point(point: &str) {
    if std::env::var_os(CRASH_ENV).is_some_and(|value| value == point) {
        std::process::exit(86);
    }
}

fn run_entry(manifest: &RunManifest) -> Value {
    json!({
        "run": manifest.run,
        "flow": manifest.flow,
        "revision": manifest.revision,
        "outcome": manifest.outcome.as_str(),
        "created_at_ms": manifest.created_at_ms,
        "finished_at_ms": manifest.finished_at_ms,
        "tasks": manifest.tasks,
        "digest": manifest.digest(),
        // What started the run (`run.context`), parsed; `null` for a run
        // submitted without one.
        "context": manifest
            .context
            .as_deref()
            .and_then(|text| serde_json::from_str::<Value>(text).ok()),
        "invocations": manifest.invocations.iter().map(|i| json!({
            "task": i.task,
            "state": i.state.as_str(),
            "epoch": i.epoch,
            "retries_used": i.retries_used,
        })).collect::<Vec<_>>(),
        "outcomes": manifest.outcomes.iter().map(|o| json!({
            "event": o.event,
            "task": o.task,
            "epoch": o.epoch,
            "status": if o.succeeded { "succeeded" } else { "failed" },
            "outcome_digest": o.outcome_digest,
            "batch": o.batch,
        })).collect::<Vec<_>>(),
    })
}

/// The bytes of `batch`'s file: its members' manifests rendered from their
/// current rows, each checked against its reserved digest. Keys sort, so
/// the same rows always give the same bytes.
fn render(store: &mut dyn Sessions, batch: &RunsBatch) -> Result<Vec<u8>, Error> {
    let (namespace, manifests) = read::session(store, Intent::Read, |session| {
        let namespace = read::deployment(session)?.namespace;
        Ok((namespace, history::batch_manifests(session, batch)?))
    })
    .map_err(store_error)?;
    let document = json!({
        "schema": RUNS_SCHEMA,
        "batch": batch.batch_id,
        "namespace": namespace,
        "incarnation": batch.incarnation,
        "reserved_at_ms": batch.reserved_at_ms,
        "runs": manifests.iter().map(run_entry).collect::<Vec<_>>(),
    });
    let mut bytes = serde_json::to_vec(&document).map_err(|_| FAILED)?;
    bytes.push(b'\n');
    Ok(bytes)
}

/// Whether an export would write: an outcome batch or run batch is open,
/// an outcome is not reserved, or a finished run's manifest is not.
/// Reads only.
pub(crate) fn pending(store: &mut dyn Sessions) -> Result<bool, Error> {
    read::session(store, Intent::Read, |session| {
        Ok(history::pending_outcomes(session)? || history::pending_runs(session)?)
    })
    .map_err(store_error)
}

/// Export everything pending of `store` to `archive`: outcome batches of at
/// most `limit` events, then run batches, until nothing is pending.
pub(crate) fn export(
    store: &mut dyn Sessions,
    backend: &str,
    archive: &Target,
    limit: u32,
) -> Result<Value, Error> {
    let mut batches = Vec::new();
    {
        let mut outbox = EngineOutbox::new(&mut *store);
        let opened = match archive {
            Target::Directory(path) => {
                directory(path)?;
                Some(HistoryArchive::open(path).map_err(|_| ARCHIVE)?)
            }
            Target::S3(_) => None,
        };
        while batches.len() < MAX_BATCHES {
            let next = match (&opened, archive) {
                (Some(opened), _) => opened.export_next(&mut outbox, limit),
                (None, Target::S3(bucket)) => {
                    export_next_objects(&Batches(bucket), &mut outbox, limit)
                }
                (None, Target::Directory(_)) => return Err(FAILED),
            };
            match next {
                Ok(Some(pin)) => batches.push(json!({"manifest":pin.path,"sha256":pin.sha256,
                    "size":pin.size})),
                Ok(None) => break,
                Err(ExportError::Archive(error)) if opened.is_none() && is_diverged(&error) => {
                    return Err(DIVERGED);
                }
                Err(ExportError::Archive(_)) if opened.is_none() => return Err(ARCHIVE),
                Err(_) => return Err(FAILED),
            }
        }
    }
    let mut runs = Vec::new();
    while runs.len() < MAX_BATCHES {
        let Some(batch) = read::session(store, Intent::Write, |session| {
            history::reserve_runs(session, MAX_RUNS_BATCH)
        })
        .map_err(store_error)?
        else {
            break;
        };
        let bytes = render(store, &batch)?;
        let name = RunsBatch::file_name(&batch.batch_id).ok_or(FAILED)?;
        match archive {
            Target::Directory(path) => place(&path.join(&name), &bytes)?,
            Target::S3(bucket) => {
                destination::put_once(bucket, &name, &bytes).map_err(|failure| match failure {
                    Failure::Diverged => DIVERGED,
                    Failure::Absent | Failure::Unavailable => ARCHIVE,
                })?;
            }
        }
        crash_point("after-write");
        let pin = HistoryRunsPin {
            sha256: blob_digest(&bytes),
            size: bytes.len() as u64,
        };
        read::session(store, Intent::Write, |session| {
            history::acknowledge_runs(session, &batch.batch_id, &pin)
        })
        .map_err(store_error)?;
        runs.push(json!({
            "batch": batch.batch_id,
            "file": name,
            "sha256": pin.sha256,
            "size": pin.size,
            "runs": batch.members.len(),
        }));
    }
    let evaluations = export_evaluations(store, archive)?;
    let (pending, counts) = read::session(store, Intent::Read, |session| {
        Ok((read::pending_history(session)?, runs_counts(session)?))
    })
    .map_err(store_error)?;
    Ok(json!({
        "schema": "rustflow.engine-history-export/1",
        "backend": backend,
        "archive": archive.describe(),
        "batches": batches,
        "run_batches": runs,
        "pending": pending,
        "archived": {
            "batches": counts.acknowledged_batches,
            "runs": counts.archived_runs,
        },
        "open_run_batch": counts.open_batch,
        "automation_evaluations": evaluations,
    }))
}

/// Write every full `automation_evaluations` chunk of every automation
/// (bytes rendered from the rows, so a chunk already in place holds the
/// same bytes). Returns `{file, sha256, size, automation, evaluations}`
/// per chunk, in automation and chunk order.
fn export_evaluations(store: &mut dyn Sessions, archive: &Target) -> Result<Vec<Value>, Error> {
    let (namespace, automations) = read::session(store, Intent::Read, |session| {
        let namespace = read::deployment(session)?.namespace;
        let mut all = Vec::new();
        let mut after: Option<String> = None;
        loop {
            let page = flow_store_api::automation::automations(session, after.as_deref(), 256)?;
            let Some(last) = page.last() else { break };
            after = Some(last.name.clone());
            all.extend(page);
        }
        Ok((namespace, all))
    })
    .map_err(store_error)?;
    let mut written = Vec::new();
    for automation in &automations {
        for chunk in 0..automation.evaluation / EVALUATION_CHUNK {
            let first = chunk * EVALUATION_CHUNK;
            let rows = read::session(store, Intent::Read, |session| {
                flow_store_api::automation::evaluations(
                    session,
                    &automation.name,
                    Some(first),
                    EVALUATION_CHUNK as u32,
                )
            })
            .map_err(store_error)?;
            // Retention may have removed rows before the destination was
            // declared: a chunk that is no longer whole is not written.
            if rows.len() as i64 != EVALUATION_CHUNK {
                continue;
            }
            let parse = |text: &str| serde_json::from_str::<Value>(text).unwrap_or(Value::Null);
            let document = json!({
                "schema": EVALUATIONS_SCHEMA,
                "namespace": namespace,
                "automation": automation.name,
                "kind": automation.kind.as_str(),
                "chunk": chunk,
                "evaluations": rows.iter().map(|e| json!({
                    "evaluation": e.evaluation,
                    "at_ms": e.at_ms,
                    "result": e.result.as_str(),
                    "revision_before": e.revision_before,
                    "revision_after": e.revision_after,
                    "requests": e.requests,
                    "cut": e.cut.as_deref().map(parse),
                    "explanation": parse(&e.explanation),
                    "run": e.run,
                })).collect::<Vec<_>>(),
            });
            let mut bytes = serde_json::to_vec(&document).map_err(|_| FAILED)?;
            bytes.push(b'\n');
            let name = format!("automation-evaluations-{}-{chunk:08}.json", automation.name);
            match archive {
                Target::Directory(path) => place(&path.join(&name), &bytes)?,
                Target::S3(bucket) => {
                    destination::put_once(bucket, &name, &bytes).map_err(
                        |failure| match failure {
                            Failure::Diverged => DIVERGED,
                            Failure::Absent | Failure::Unavailable => ARCHIVE,
                        },
                    )?;
                }
            }
            written.push(json!({"file": name, "sha256": blob_digest(&bytes),
                "size": bytes.len(), "automation": automation.name,
                "evaluations": rows.len()}));
        }
    }
    Ok(written)
}

/// The manifest of removed run `run` from the one file or object of its
/// tombstone's batch in `archive`, checked against the batch's
/// acknowledged `pin`. Reads no other batch.
pub(crate) fn archived_run(
    archive: &Target,
    batch: &str,
    pin: &HistoryRunsPin,
    run: &str,
) -> Result<Value, Error> {
    let name = RunsBatch::file_name(batch).ok_or(MISSING)?;
    if pin.size > MAX_RUNS_FILE {
        return Err(DIVERGED);
    }
    let bytes = match archive {
        Target::Directory(archive) => {
            let path = archive.join(&name);
            let size = fs::metadata(&path).map_err(|_| MISSING)?.len();
            if size != pin.size {
                return Err(DIVERGED);
            }
            fs::read(&path).map_err(|_| MISSING)?
        }
        Target::S3(bucket) => {
            destination::get(bucket, &name, pin.size).map_err(|failure| match failure {
                Failure::Absent => MISSING,
                Failure::Diverged => DIVERGED,
                Failure::Unavailable => UNREACHABLE,
            })?
        }
    };
    if bytes.len() as u64 != pin.size || blob_digest(&bytes) != pin.sha256 {
        return Err(DIVERGED);
    }
    let document: Value = serde_json::from_slice(&bytes).map_err(|_| DIVERGED)?;
    if document["schema"] != RUNS_SCHEMA || document["batch"] != batch {
        return Err(DIVERGED);
    }
    let entry = document["runs"]
        .as_array()
        .and_then(|runs| runs.iter().find(|entry| entry["run"] == run))
        .ok_or(DIVERGED)?;
    Ok(json!({"file": name, "sha256": pin.sha256, "size": pin.size, "run": entry}))
}
