//! History export of an execution-engine deployment (`rflow history
//! export-engine`, the `history.export` maintenance job): accepted outcomes
//! as Parquet batches with their manifests ([`HistoryArchive`]), then the
//! manifests of finished runs ([`flow_store_api::history`]), one file per
//! batch, each acknowledged in the store once in place. A registered flow
//! with `generate.history.export: false` has none of its outcomes or runs
//! reserved; the flows are read just before the reservation, so an apply
//! between the two takes effect at the next export.
//!
//! ```text
//! DIR/batch-<hex>.json, DIR/outcomes-<hex>.parquet   outcome batches
//! DIR/runs-<hex>.json                                rustflow.history-runs/1
//! DIR/automation-evaluations-<hex>.json              rustflow.history-automation-evaluations/1
//! ```
//!
//! The `automation_evaluations` dataset: batches of one automation's
//! evaluations `(first, last]` above its `exported_evaluation` watermark
//! ([`flow_store_api::history::reserve_evaluations`]), at most `limit`
//! (the outcome batch limit) wide. A live automation's batch waits until it
//! is full; an ended automation's remainder goes in one last batch. Each is
//! reserved, written, and acknowledged, and the acknowledgement records the
//! file's pin and moves the watermark to `last` in one transaction. While a
//! history destination is applied, `retention.automation` removes only
//! evaluations at or below the watermark.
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
use flow_engine::generation::{Export as GeneratedExport, FlowExports};
use flow_model::Error;
use flow_model::identity::blob_digest;
use flow_store::native_history::{
    EngineOutbox, HistoryArchive, HistoryOutbox, is_diverged, publish_objects,
};
use flow_store_api::history::{
    self, HistoryRunsPin, MAX_EVALUATION_BATCH, MAX_RUNS_BATCH, RunManifest, RunsBatch, runs_counts,
};
use flow_store_api::partitions::EvaluationBatchRow;
use flow_store_api::read::{self, Sessions};
use flow_store_api::{Intent, StoreError};
use serde_json::{Value, json};
use std::fs;
use std::io::Write;
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
use std::path::Path;

const EVALUATIONS_SCHEMA: &str = "rustflow.history-automation-evaluations/1";

/// Test hook: `after-write` exits with status 86 once a run batch's file is
/// in place, before its acknowledgement; `after-outcomes-write` once an
/// outcome batch's Parquet file and manifest are, before its
/// acknowledgement.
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

fn run_entry(namespace: &str, manifest: &RunManifest) -> Value {
    let mut entry = json!({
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
        // The units its ordered invocations occupied and guard 9's
        // retained decisions, each gate tree parsed.
        "order_units": manifest.order_units.iter().map(|u| json!({
            "task": u.task,
            "stream": u.stream,
            "position": u.position,
            "label": u.label,
        })).collect::<Vec<_>>(),
        "gate_decisions": manifest.gate_decisions.iter().map(|g| json!({
            "task": g.task,
            "epoch": g.epoch,
            "kind": g.kind.as_str(),
            "gates": serde_json::from_str::<Value>(&g.gates).unwrap_or(Value::Null),
            "cut_ms": g.cut_ms,
            "decided_at_ms": g.decided_at_ms,
        })).collect::<Vec<_>>(),
    });
    // A partitioned run's pinned selections, input slices and per-slice
    // records; absent for a run with none, so its entry is unchanged.
    if !manifest.partitions.is_empty() {
        entry["partitions"] = manifest
            .partitions
            .iter()
            .map(|p| {
                json!({
                    "domain": p.domain,
                    "revision": p.revision,
                    "selection": serde_json::from_str::<Value>(&p.selection).unwrap_or(Value::Null),
                    "count": p.count,
                })
            })
            .collect();
    }
    let record = |commit: &str, asset: &str, key: Option<&str>| {
        flow_engine::assets::materialization_id(namespace, commit, asset, key)
    };
    if !manifest.asset_inputs.is_empty() {
        entry["asset_inputs"] = manifest
            .asset_inputs
            .iter()
            .map(|i| {
                let key = (!i.partition_key.is_empty()).then_some(i.partition_key.as_str());
                json!({
                    "task": i.task,
                    "parameter": i.parameter,
                    "partition": key,
                    "asset": i.asset,
                    "state": i.state.as_str(),
                    "commit": i.commit,
                    "slot": i.slot,
                    "source_run": i.source_run,
                    "materialization": i.commit.as_deref().map(|c| record(c, &i.asset, key)),
                    "epoch": i.epoch,
                    "resolved_at_ms": i.resolved_at_ms,
                })
            })
            .collect();
    }
    if !manifest.records.is_empty() {
        entry["records"] = manifest
            .records
            .iter()
            .map(|r| {
                json!({
                    "task": r.task,
                    "asset": r.asset,
                    "partition": r.partition,
                    "coverage": r.coverage.as_str(),
                    "commit": r.commit,
                    "slot": (!r.slot.is_empty()).then_some(r.slot.as_str()),
                    "materialization": record(&r.commit, &r.asset, r.partition.as_deref()),
                    "order_key": r.order_key,
                    "accepted_at_ms": r.accepted_at_ms,
                    "checks": r.checks.iter().map(|(check, severity, verdict)| json!({
                        "check": check,
                        "severity": severity.as_str(),
                        "verdict": verdict.as_str(),
                    })).collect::<Vec<_>>(),
                })
            })
            .collect();
    }
    // A capturing run's polls and a consuming run's decided versions;
    // absent for a run with neither, so its entry is unchanged.
    if !manifest.polls.is_empty() {
        entry["polls"] = manifest
            .polls
            .iter()
            .map(|p| {
                json!({
                    "source": p.source,
                    "revision": p.revision,
                    "coverage": p.coverage.as_str(),
                    "commit": p.commit,
                    "task": p.task,
                    "epoch": p.epoch,
                    "cursor": p.cursor,
                    "range": p.range.as_deref().and_then(|r| serde_json::from_str::<Value>(r).ok()),
                    "gap": p.gap.as_deref().and_then(|g| serde_json::from_str::<Value>(g).ok()),
                    "schema": p.schema_digest,
                    "schema_changed": p.schema_changed,
                    "landed": p.landed,
                    "accepted_at_ms": p.accepted_at_ms,
                })
            })
            .collect();
    }
    if !manifest.applications.is_empty() {
        entry["applications"] = manifest
            .applications
            .iter()
            .map(|a| {
                json!({
                    "consumer": a.consumer,
                    "generation": a.generation,
                    "asset": a.asset,
                    "partition": a.partition,
                    "commit": a.commit,
                    "materialization": record(&a.commit, &a.asset, a.partition.as_deref()),
                    "state": a.state.as_str(),
                    "reason": a.reason,
                    "task": a.task,
                    "epoch": a.epoch,
                    "operation": a.operation,
                    "sequence": a.sequence,
                    "admitted_at_ms": a.admitted_at_ms,
                    "decided_at_ms": a.decided_at_ms,
                    "confirmed_commit": a.confirmed_commit,
                    "changed_rows": a.changed_rows,
                    "receipt": a.receipt,
                })
            })
            .collect();
    }
    entry
}

/// The bytes of `batch`'s file: its members' manifests rendered from their
/// current rows, each checked against its reserved digest. Keys sort, so
/// the same rows always give the same bytes.
fn render(store: &mut dyn Sessions, batch: &RunsBatch) -> Result<Vec<u8>, Error> {
    let (namespace, manifests, domains) = read::session(store, Intent::Read, |session| {
        let namespace = read::deployment(session)?.namespace;
        let manifests = history::batch_manifests(session, batch)?;
        let domains = history::batch_domains(session, &manifests)?;
        Ok((namespace, manifests, domains))
    })
    .map_err(store_error)?;
    let mut document = json!({
        "schema": RUNS_SCHEMA,
        "batch": batch.batch_id,
        "namespace": namespace,
        "incarnation": batch.incarnation,
        "reserved_at_ms": batch.reserved_at_ms,
        "runs": manifests.iter().map(|m| run_entry(&namespace, m)).collect::<Vec<_>>(),
    });
    // Each (domain, revision) the batch's runs pinned, with its definition
    // then and a static or dynamic domain's members at that revision, so a
    // selection reads without the database. Absent when none is pinned.
    if !domains.is_empty() {
        document["partition_domains"] = domains
            .iter()
            .map(|d| {
                json!({
                    "domain": d.domain,
                    "kind": d.kind.as_str(),
                    "revision": d.revision,
                    "definition_revision": d.definition_revision,
                    "digest": d.digest,
                    "definition": serde_json::from_str::<Value>(&d.document).unwrap_or(Value::Null),
                    "members": d.members,
                })
            })
            .collect();
    }
    let mut bytes = serde_json::to_vec(&document).map_err(|_| FAILED)?;
    bytes.push(b'\n');
    Ok(bytes)
}

/// The flows whose `generate.history.export: false` override leaves their
/// runs out of history: their outcomes and manifests are never exported
/// ([`flow_engine::generation::FlowExports`]).
fn excluded(session: &mut dyn read::Session) -> Result<Vec<String>, StoreError> {
    Ok(FlowExports::of_documents(&read::flows(session)?)?.excluded(GeneratedExport::History))
}

/// Whether an export would write: an outcome, run or evaluation batch is
/// open, an outcome is not reserved, a finished run's manifest is not, or
/// an automation has an evaluation batch due. Reads only.
pub(crate) fn pending(store: &mut dyn Sessions) -> Result<bool, Error> {
    read::session(store, Intent::Read, |session| {
        let excluded = excluded(session)?;
        Ok(history::pending_outcomes(session, &excluded)?
            || history::pending_runs(session, &excluded)?
            || history::pending_evaluations(session, MAX_EVALUATION_BATCH)?)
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
    let excluded = read::session(store, Intent::Read, excluded).map_err(store_error)?;
    let mut batches = Vec::new();
    {
        let mut outbox = EngineOutbox::new(&mut *store).excluding(excluded.clone());
        let opened = match archive {
            Target::Directory(path) => {
                directory(path)?;
                Some(HistoryArchive::open(path).map_err(|_| ARCHIVE)?)
            }
            Target::S3(_) => None,
        };
        while batches.len() < MAX_BATCHES {
            let Some(batch) = outbox.reserve_history(limit).map_err(store_error)? else {
                break;
            };
            let durable = match (&opened, archive) {
                (Some(opened), _) => opened.publish(&batch).map_err(|_| FAILED)?,
                (None, Target::S3(bucket)) => {
                    publish_objects(&Batches(bucket), &batch).map_err(|error| {
                        if is_diverged(&error) {
                            DIVERGED
                        } else {
                            ARCHIVE
                        }
                    })?
                }
                (None, Target::Directory(_)) => return Err(FAILED),
            };
            crash_point("after-outcomes-write");
            outbox.acknowledge_history(&durable).map_err(store_error)?;
            let pin = durable.batch().manifest.as_ref().ok_or(FAILED)?;
            batches.push(json!({"manifest":pin.path,"sha256":pin.sha256,"size":pin.size}));
        }
    }
    let mut runs = Vec::new();
    while runs.len() < MAX_BATCHES {
        let Some(batch) = read::session(store, Intent::Write, |session| {
            history::reserve_runs(session, MAX_RUNS_BATCH, &excluded)
        })
        .map_err(store_error)?
        else {
            break;
        };
        let bytes = render(store, &batch)?;
        let name = RunsBatch::file_name(&batch.batch_id).ok_or(FAILED)?;
        publish(archive, &name, &bytes)?;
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
    let evaluations = export_evaluations(store, archive, limit.min(MAX_EVALUATION_BATCH))?;
    let (pending, counts) = read::session(store, Intent::Read, |session| {
        Ok((
            read::pending_history(session, &excluded)?,
            runs_counts(session)?,
        ))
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

/// Place `bytes` as `name` in `archive`, once.
fn publish(archive: &Target, name: &str, bytes: &[u8]) -> Result<(), Error> {
    match archive {
        Target::Directory(path) => place(&path.join(name), bytes),
        Target::S3(bucket) => {
            destination::put_once(bucket, name, bytes).map_err(|failure| match failure {
                Failure::Diverged => DIVERGED,
                Failure::Absent | Failure::Unavailable => ARCHIVE,
            })
        }
    }
}

/// The bytes of evaluation batch `batch`'s file, rendered from its rows,
/// and how many rows it holds. Keys sort, so the same rows always give the
/// same bytes.
fn render_evaluations(
    store: &mut dyn Sessions,
    batch: &EvaluationBatchRow,
) -> Result<(Vec<u8>, usize), Error> {
    let (namespace, kind, rows) = read::session(store, Intent::Read, |session| {
        let namespace = read::deployment(session)?.namespace;
        let kind = flow_store_api::automation::automation(session, &batch.automation, false)?
            .map(|row| row.kind.as_str());
        Ok((namespace, kind, history::batch_evaluations(session, batch)?))
    })
    .map_err(store_error)?;
    let parse = |text: &str| serde_json::from_str::<Value>(text).unwrap_or(Value::Null);
    let document = json!({
        "schema": EVALUATIONS_SCHEMA,
        "batch": batch.batch,
        "namespace": namespace,
        "incarnation": batch.incarnation,
        "reserved_at_ms": batch.reserved_at_ms,
        "automation": batch.automation,
        "kind": kind,
        "first_evaluation": batch.first_evaluation,
        "last_evaluation": batch.last_evaluation,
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
    Ok((bytes, rows.len()))
}

/// Export every due `automation_evaluations` batch of at most `limit`
/// evaluations: reserve, write, acknowledge, until none is due. Returns
/// `{batch, file, sha256, size, automation, first_evaluation,
/// last_evaluation, evaluations}` per batch, in export order.
fn export_evaluations(
    store: &mut dyn Sessions,
    archive: &Target,
    limit: u32,
) -> Result<Vec<Value>, Error> {
    let mut written = Vec::new();
    while written.len() < MAX_BATCHES {
        let Some(batch) = read::session(store, Intent::Write, |session| {
            history::reserve_evaluations(session, limit)
        })
        .map_err(store_error)?
        else {
            break;
        };
        let (bytes, count) = render_evaluations(store, &batch)?;
        let name = history::evaluations_file_name(&batch.batch).ok_or(FAILED)?;
        publish(archive, &name, &bytes)?;
        crash_point("after-evaluations-write");
        let pin = HistoryRunsPin {
            sha256: blob_digest(&bytes),
            size: bytes.len() as u64,
        };
        read::session(store, Intent::Write, |session| {
            history::acknowledge_evaluations(session, &batch.batch, &pin)
        })
        .map_err(store_error)?;
        written.push(json!({
            "batch": batch.batch,
            "file": name,
            "sha256": pin.sha256,
            "size": pin.size,
            "automation": batch.automation,
            "first_evaluation": batch.first_evaluation,
            "last_evaluation": batch.last_evaluation,
            "evaluations": count,
        }));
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

#[cfg(test)]
mod tests {
    use super::*;
    use flow_store_api::{
        AutomationEvaluationRow, AutomationKind, AutomationRow, AutomationState, EvaluationResult,
        Mutation, Store, Tx,
    };

    fn automation(name: &str, state: AutomationState, evaluation: i64) -> AutomationRow {
        AutomationRow {
            name: name.into(),
            kind: AutomationKind::Schedule,
            flow: Some("etl".into()),
            state,
            digest: blob_digest(name.as_bytes()),
            document: "{}".into(),
            managed_by: "project:sales".into(),
            changed_generation: 1,
            pinned_revision: None,
            cursor: None,
            revision: 0,
            evaluation,
            evaluation_run: None,
            due_at_ms: None,
            paused_at_ms: None,
            last_evaluated_at_ms: None,
            last_result: None,
            changed_at_ms: 1,
        }
    }

    fn evaluation(automation: &str, number: i64) -> AutomationEvaluationRow {
        AutomationEvaluationRow {
            automation: automation.into(),
            evaluation: number,
            at_ms: 10 * number,
            result: EvaluationResult::Requested,
            revision_before: number - 1,
            revision_after: number,
            requests: 1,
            cut: Some(format!("{{\"at_ms\":{}}}", 10 * number)),
            explanation: "[]".into(),
            run: None,
        }
    }

    fn exported(store: &mut flow_store::v2::SqliteStore, name: &str) -> i64 {
        let mut tx = store.begin(Intent::Read).unwrap();
        tx.load_evaluation_export(name)
            .unwrap()
            .unwrap()
            .exported_evaluation
    }

    /// The `automation_evaluations` dataset in batches of the export's
    /// limit (2 here, standing in for the default 256): a live automation's
    /// full batches only, an ended one's remainder, each file once, and a
    /// second export finds nothing due and writes nothing.
    #[test]
    fn evaluation_batches_follow_the_limit_and_move_the_watermark_once() {
        let dir = std::env::temp_dir().join(format!(
            "rf-history-evaluations-{}-{:?}",
            std::process::id(),
            std::time::SystemTime::now()
        ));
        fs::create_dir_all(&dir).unwrap();
        let mut store =
            flow_store::v2::SqliteStore::initialize(&dir.join("engine.sqlite3"), "deployment")
                .unwrap();
        let mut rows = vec![
            Mutation::InsertAutomation(automation("live", AutomationState::Active, 5)),
            Mutation::InsertAutomation(automation("retired", AutomationState::Retired, 3)),
        ];
        rows.extend((1..=5).map(|n| Mutation::InsertEvaluation(evaluation("live", n))));
        rows.extend((1..=3).map(|n| Mutation::InsertEvaluation(evaluation("retired", n))));
        let mut tx = store.begin(Intent::Write).unwrap();
        tx.apply(rows).unwrap();
        tx.commit().unwrap();
        let archive = Target::Directory(dir.join("archive"));
        // The ended automation is due whatever the limit.
        assert!(pending(&mut store).unwrap());
        let reply = export(&mut store, "sqlite", &archive, 2).unwrap();
        let batches = reply["automation_evaluations"].as_array().unwrap();
        let ranges: Vec<_> = batches
            .iter()
            .map(|b| {
                (
                    b["automation"].as_str().unwrap().to_owned(),
                    b["first_evaluation"].as_i64().unwrap(),
                    b["last_evaluation"].as_i64().unwrap(),
                    b["evaluations"].as_u64().unwrap(),
                )
            })
            .collect();
        assert_eq!(
            ranges,
            [
                ("live".to_owned(), 0, 2, 2),
                ("live".to_owned(), 2, 4, 2),
                ("retired".to_owned(), 0, 2, 2),
                ("retired".to_owned(), 2, 3, 1),
            ]
        );
        assert_eq!(exported(&mut store, "live"), 4);
        assert_eq!(exported(&mut store, "retired"), 3);
        for batch in batches {
            let file = dir.join("archive").join(batch["file"].as_str().unwrap());
            let bytes = fs::read(&file).unwrap();
            assert_eq!(blob_digest(&bytes), batch["sha256"].as_str().unwrap());
            let document: Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(document["schema"], EVALUATIONS_SCHEMA);
            assert_eq!(document["batch"], batch["batch"]);
            assert_eq!(document["kind"], "schedule");
            let numbers: Vec<i64> = document["evaluations"]
                .as_array()
                .unwrap()
                .iter()
                .map(|e| e["evaluation"].as_i64().unwrap())
                .collect();
            let first = batch["first_evaluation"].as_i64().unwrap();
            let last = batch["last_evaluation"].as_i64().unwrap();
            assert_eq!(numbers, ((first + 1)..=last).collect::<Vec<_>>());
        }
        // The live automation's fifth evaluation waits for a full batch of
        // the job's default limit; the job finds nothing due.
        assert!(!pending(&mut store).unwrap());
        let again = export(&mut store, "sqlite", &archive, 2).unwrap();
        assert!(
            again["automation_evaluations"]
                .as_array()
                .unwrap()
                .is_empty()
        );
        // Under a limit of 1 it is a full batch.
        let last = export(&mut store, "sqlite", &archive, 1).unwrap();
        assert_eq!(last["automation_evaluations"].as_array().unwrap().len(), 1);
        assert_eq!(exported(&mut store, "live"), 5);
        let _ = fs::remove_dir_all(&dir);
    }
}
