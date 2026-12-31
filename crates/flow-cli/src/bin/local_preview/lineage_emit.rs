//! Durable OpenLineage emission (`rflow lineage emit`, the `lineage.emit`
//! maintenance job): the deployment's events, reserved under a batch in the
//! store ([`flow_store_api::lineage`]), written as one immutable NDJSON
//! segment and one manifest per batch to each destination (a directory, or
//! an S3 bucket and prefix: [`super::super::destination`]), then
//! acknowledged.
//!
//! ```text
//! DIR/segments/<reserved_at_ms:016>-<hex>.ndjson   one event per line
//! DIR/manifests/<reserved_at_ms:016>-<hex>.json    rustflow.lineage-segment/1
//! ```
//!
//! `<hex>` is the batch digest, so names sort in reservation order; an S3
//! destination holds the same names as keys under its prefix. A file is
//! written to a temporary name, synced and linked into place without
//! replacing anything, and an object is placed with a conditional write that
//! never replaces one; a file or object already in place must hold the same
//! bytes. The acknowledgement is recorded only once every destination holds
//! both.
//! A stop between the write and the acknowledgement leaves the batch open:
//! the next emission resumes it and renders the same members from a fresh
//! snapshot to the same bytes, which it finds already in place. Delivery is
//! at least once; a consumer deduplicates a run event by `(runId,
//! eventType, eventTime)`, and a declared job or dataset event (emitted once
//! per plan revision) by its namespace, name and `planRevision`.

use super::super::destination::{self, Failure, Target};
use super::{Exporters, deployment_snapshot};
use flow_model::Error;
use flow_model::identity::blob_digest;
use flow_store_api::lineage::{
    self, LineageBatch, LineageMember, LineagePin, MAX_LINEAGE_BATCH, lineage_counts,
};
use flow_store_api::read::{self, Sessions};
use flow_store_api::{Intent, StoreError};
use serde_json::{Value, json};
use std::collections::BTreeSet;
use std::fs;
use std::io::Write;
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
use std::path::Path;

/// Test hook: `after-write` exits with status 86 once every destination
/// holds the batch's segment and manifest, before the acknowledgement.
pub(crate) const CRASH_ENV: &str = "RUSTFLOW_LINEAGE_CRASH";
/// Default events per batch.
pub(crate) const DEFAULT_LIMIT: u32 = 1024;
/// Most batches one emission writes before it returns.
const MAX_BATCHES: usize = 1024;
const SCHEMA: &str = "rustflow.lineage-segment/1";

const FAILED: Error = Error("LINEAGE_EMIT_FAILED");
const DESTINATION: Error = Error("LINEAGE_DESTINATION_FAILED");
const DIVERGED: Error = Error("LINEAGE_SEGMENT_DIVERGED");
const INCOMPLETE: Error = Error("LINEAGE_BATCH_UNAVAILABLE");

/// One exporter event: its identity, family, native run, whether it is the
/// run's terminal event, and the event or, when skipped as too large, its
/// diagnostic.
pub(crate) type Emitted = (
    String,
    &'static str,
    Option<String>,
    bool,
    Result<Value, Value>,
);
/// The deployment's job namespace and its events in event order.
pub(crate) type Emission = (String, Vec<Emitted>);

/// What to emit.
#[derive(Debug, Clone)]
pub(crate) struct Options {
    /// Families of `generate.lineage.events`; new batches reserve only
    /// these.
    pub events: Vec<String>,
    pub failure_messages: bool,
    /// `--include-evaluations`: sensor and recovery evaluator runs are emitted.
    pub include_evaluations: bool,
    /// `--source`: declared task events carry their source text.
    pub source: bool,
    pub limit: u32,
}

impl Options {
    /// Parse `--events run,job,dataset`, `--failure-messages`,
    /// `--include-evaluations`, `--source` and `--limit N`.
    pub(crate) fn parse(args: &[std::ffi::OsString]) -> Result<Self, Error> {
        let usage = Error("INVALID_ARGUMENTS");
        let mut out = Self {
            events: flow_engine::lineage::FAMILIES
                .iter()
                .map(|f| (*f).to_owned())
                .collect(),
            failure_messages: false,
            include_evaluations: false,
            source: false,
            limit: DEFAULT_LIMIT,
        };
        let mut rest = args.iter();
        while let Some(arg) = rest.next() {
            let mut value = || rest.next().and_then(|v| v.to_str()).ok_or(usage);
            match arg.to_str() {
                Some("--failure-messages") => out.failure_messages = true,
                Some("--include-evaluations") => out.include_evaluations = true,
                Some("--source") => out.source = true,
                Some("--events") => {
                    let listed: Vec<String> = value()?.split(',').map(str::to_owned).collect();
                    if listed.is_empty()
                        || listed
                            .iter()
                            .any(|f| !flow_engine::lineage::FAMILIES.contains(&f.as_str()))
                    {
                        return Err(usage);
                    }
                    out.events = listed;
                }
                Some("--limit") => {
                    out.limit = value()?
                        .parse()
                        .ok()
                        .filter(|n| (1..=MAX_LINEAGE_BATCH).contains(n))
                        .ok_or(usage)?;
                }
                _ => return Err(usage),
            }
        }
        Ok(out)
    }
}

fn store_error(error: StoreError) -> Error {
    match error {
        StoreError::Format { .. } => Error("ENGINE_STORE_FORMAT"),
        // A login without the deployment's runtime role (AZ-01).
        StoreError::Denied(_) => Error("DEPLOY_PERMISSION"),
        _ => FAILED,
    }
}

fn member(event: &Emitted) -> LineageMember {
    LineageMember {
        event: event.0.clone(),
        run: event.2.clone(),
        last: event.3,
    }
}

/// The events of one snapshot that new batches may reserve.
fn candidates(emission: &Emission, options: &Options) -> Vec<LineageMember> {
    emission
        .1
        .iter()
        .filter(|event| options.events.iter().any(|family| family == event.1))
        .map(member)
        .collect()
}

fn emission(
    store: &mut dyn Sessions,
    exporters: &Exporters,
    options: &Options,
) -> Result<Emission, Error> {
    let snapshot = deployment_snapshot(store, exporters.max_rows)?;
    (exporters.emission)(
        &snapshot,
        options.failure_messages,
        options.include_evaluations,
        options.source,
    )
}

/// Whether [`emit`] would write a batch: one is open or an event of the
/// selected families is not reserved yet. Reads only.
pub(crate) fn pending(
    store: &mut dyn Sessions,
    exporters: &Exporters,
    options: &Options,
) -> Result<bool, Error> {
    let emission = emission(store, exporters, options)?;
    let candidates = candidates(&emission, options);
    read::session(store, Intent::Read, |session| {
        lineage::pending_lineage(session, &candidates)
    })
    .map_err(store_error)
}

/// The rendered files of one batch.
struct Rendered {
    name: String,
    segment: Vec<u8>,
    manifest: Vec<u8>,
    events: usize,
    skipped: usize,
}

/// Render `batch` from `emission`, or `None` when the snapshot lacks a
/// member (a newer emitter reserved it from a newer snapshot).
fn render(batch: &LineageBatch, emission: &Emission) -> Result<Option<Rendered>, Error> {
    let mut segment = Vec::new();
    let mut skipped = Vec::new();
    let mut found = BTreeSet::new();
    let mut events = 0;
    for event in &emission.1 {
        if !batch.holds(&event.0) || !found.insert(event.0.as_str()) {
            continue;
        }
        match &event.4 {
            Ok(value) => {
                serde_json::to_writer(&mut segment, value).map_err(|_| FAILED)?;
                segment.push(b'\n');
                events += 1;
            }
            Err(diagnostic) => skipped.push(diagnostic.clone()),
        }
    }
    if found.len() != batch.members.len() {
        return Ok(None);
    }
    let hex = batch
        .batch_id
        .strip_prefix("sha256:")
        .ok_or(FAILED)?
        .to_owned();
    let name = format!("{:016}-{hex}", batch.reserved_at_ms.max(0));
    let manifest = json!({
        "schema": SCHEMA,
        "batch": batch.batch_id,
        "namespace": emission.0,
        "reserved_at_ms": batch.reserved_at_ms,
        "segment": {
            "path": format!("segments/{name}.ndjson"),
            "sha256": blob_digest(&segment),
            "size": segment.len(),
            "events": events,
        },
        "skipped": skipped,
        "dedupe": {
            "run": ["runId", "eventType", "eventTime"],
            "declared": ["namespace", "name", "planRevision"],
        },
    });
    let mut manifest = serde_json::to_vec(&manifest).map_err(|_| FAILED)?;
    manifest.push(b'\n');
    Ok(Some(Rendered {
        name,
        segment,
        manifest,
        events,
        skipped: skipped.len(),
    }))
}

fn sync_dir(path: &Path) -> Result<(), Error> {
    fs::File::open(path)
        .and_then(|dir| dir.sync_all())
        .map_err(|_| DESTINATION)
}

fn directory(path: &Path) -> Result<(), Error> {
    match fs::DirBuilder::new().mode(0o700).create(path) {
        Ok(()) => sync_dir(path.parent().unwrap_or(Path::new("/"))),
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists && path.is_dir() => Ok(()),
        Err(_) => Err(DESTINATION),
    }
}

/// Place `bytes` at `path` once: write a synced temporary file and link it
/// into place, never replacing a file. A file already there must hold the
/// same bytes.
fn place(path: &Path, bytes: &[u8]) -> Result<(), Error> {
    if let Ok(existing) = fs::read(path) {
        return if existing == bytes {
            Ok(())
        } else {
            Err(DIVERGED)
        };
    }
    let parent = path.parent().ok_or(DESTINATION)?;
    let temporary = parent.join(format!(
        ".{}.{}.tmp",
        path.file_name()
            .and_then(|n| n.to_str())
            .ok_or(DESTINATION)?,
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
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
            if fs::read(path).map_err(|_| DESTINATION)? == bytes {
                Ok(())
            } else {
                Err(DIVERGED)
            }
        }
        Err(_) => Err(DESTINATION),
    }
}

fn write(destination: &Target, rendered: &Rendered) -> Result<(), Error> {
    let segment = format!("segments/{}.ndjson", rendered.name);
    let manifest = format!("manifests/{}.json", rendered.name);
    let destination = match destination {
        Target::Directory(destination) => destination,
        Target::S3(store) => {
            // The segment first: a manifest never names a segment not in place.
            return destination::put_once(store, &segment, &rendered.segment)
                .and_then(|()| destination::put_once(store, &manifest, &rendered.manifest))
                .map_err(|failure| match failure {
                    Failure::Diverged => DIVERGED,
                    Failure::Absent | Failure::Unavailable => DESTINATION,
                });
        }
    };
    directory(destination)?;
    let segments = destination.join("segments");
    let manifests = destination.join("manifests");
    directory(&segments)?;
    directory(&manifests)?;
    // The segment first: a manifest never names a segment not in place.
    place(&destination.join(&segment), &rendered.segment)?;
    place(&destination.join(&manifest), &rendered.manifest)
}

fn crash_point(point: &str) {
    if std::env::var_os(CRASH_ENV).is_some_and(|value| value == point) {
        std::process::exit(86);
    }
}

/// Emit every pending batch of `store` to every destination: resume the
/// open batch, else reserve the next one, write it everywhere, then
/// acknowledge it, until nothing is pending.
pub(crate) fn emit(
    store: &mut dyn Sessions,
    backend: &str,
    exporters: &Exporters,
    destinations: &[Target],
    options: &Options,
) -> Result<Value, Error> {
    if destinations.is_empty()
        || destinations
            .iter()
            .any(|d| matches!(d, Target::Directory(path) if !path.is_absolute()))
    {
        return Err(Error("INVALID_ARGUMENTS"));
    }
    let mut written = Vec::new();
    let mut snapshot = emission(store, exporters, options)?;
    let mut fresh = true;
    while written.len() < MAX_BATCHES {
        let candidates = candidates(&snapshot, options);
        let Some(batch) = read::session(store, Intent::Write, |session| {
            lineage::reserve_lineage(session, &candidates, options.limit)
        })
        .map_err(store_error)?
        else {
            break;
        };
        let rendered = match render(&batch, &snapshot)? {
            Some(rendered) => rendered,
            // Reserved by another emitter from a newer snapshot.
            None if !fresh => {
                snapshot = emission(store, exporters, options)?;
                fresh = true;
                continue;
            }
            None => return Err(INCOMPLETE),
        };
        for destination in destinations {
            write(destination, &rendered)?;
        }
        crash_point("after-write");
        let pin = LineagePin {
            sha256: blob_digest(&rendered.manifest),
            size: rendered.manifest.len() as u64,
        };
        read::session(store, Intent::Write, |session| {
            lineage::acknowledge_lineage(session, &batch.batch_id, &pin)
        })
        .map_err(store_error)?;
        fresh = false;
        written.push(json!({
            "batch": batch.batch_id,
            "manifest": format!("manifests/{}.json", rendered.name),
            "segment": format!("segments/{}.ndjson", rendered.name),
            "sha256": pin.sha256,
            "size": pin.size,
            "events": rendered.events,
            "skipped": rendered.skipped,
        }));
    }
    let counts = read::session(store, Intent::Read, lineage_counts).map_err(store_error)?;
    Ok(json!({
        "schema": "rustflow.lineage-emit/1",
        "backend": backend,
        "namespace": snapshot.0,
        "destinations": destinations.iter().map(Target::describe).collect::<Vec<_>>(),
        "batches": written,
        "acknowledged": {
            "batches": counts.acknowledged_batches,
            "events": counts.acknowledged_events,
        },
        "open_batch": counts.open_batch,
    }))
}
