//! `rflow lineage imports list|show|step` and the importer of the
//! `lineage.import` maintenance job (CAP-05): OpenLineage records read from
//! the locations the applied project's `lineage.imports` names, kept with
//! their raw bytes and where they were read, then projected. Every answer
//! is one JSON document; `--json` says so explicitly.
//!
//! ```text
//! rflow lineage imports list
//! rflow lineage imports show NAME [--after ORDINAL] [--limit N] [--raw]
//! rflow lineage imports step
//! ```
//!
//! One step, for each applied import in name order:
//!
//! 1. project every acknowledged occurrence not projected yet, from its
//!    stored bytes alone (a step stopped after its acknowledgement left
//!    them);
//! 2. list the location's objects (a directory's regular files whose names
//!    do not start with `.`, or the keys under an S3 prefix), in name
//!    order;
//! 3. for an object with bytes past its progress, read it, check that the
//!    bytes it consumed before are unchanged (else `diverged`, or
//!    `truncated` when it is shorter), split the new bytes into records
//!    ([`flow_engine::lineage_import::records`]), classify each and
//!    acknowledge them with the new progress in one transaction;
//! 4. project what it acknowledged.
//!
//! No step writes a run, an attempt, a materialization or a fact a
//! condition reads: an imported event is an observation only and never
//! triggers a run.

use super::super::destination::{self, Target};
use super::{Backend, Error, PostgresStore, Profile, Result, refused, write_response};
use super::{engine_error, store_error};
use flow_engine::Engine;
use flow_engine::lineage_import::{self as import, ImportSource, LineageImports, Projected};
use flow_model::identity::blob_digest;
use flow_store_api::lineage_import::{
    self as stored, Acknowledgement, MAX_ACK_RECORDS, MAX_OCCURRENCE_PAGE, MAX_RECORD_BYTES,
    NewOccurrence, Occurrence,
};
use flow_store_api::read::{self, Sessions};
use flow_store_api::{Intent, StoreError};
use serde_json::{Value as Json, json};
use std::ffi::OsString;
use std::io::{Read, Seek, SeekFrom};
use std::path::Path;

/// Test hook: `after-raw` exits with status 86 once a step acknowledged
/// its first records, before it projects them.
pub(crate) const CRASH_ENV: &str = "RUSTFLOW_LINEAGE_IMPORT_CRASH";
/// Largest object a step reads.
pub(crate) const MAX_OBJECT_BYTES: u64 = 64 << 20;
/// Most objects of one location a step reads.
const MAX_OBJECTS: usize = 10_000;
/// S3 listing page.
const LIST_PAGE: u32 = 1000;
/// Occurrences `show` prints by default.
const SHOW_PAGE: u32 = 100;

const LINEAGE_IMPORT_FAILED: &str = "LINEAGE_IMPORT_FAILED";
const LINEAGE_IMPORT_UNKNOWN: &str = "LINEAGE_IMPORT_UNKNOWN";
const LINEAGE_IMPORT_NONE: &str = "LINEAGE_IMPORT_NONE";
const LINEAGE_IMPORT_UNAVAILABLE: &str = "LINEAGE_IMPORT_UNAVAILABLE";
const LINEAGE_IMPORT_DIVERGED: &str = "LINEAGE_IMPORT_DIVERGED";
const LINEAGE_IMPORT_RELOCATED: &str = "LINEAGE_IMPORT_RELOCATED";

fn store_failed(error: StoreError) -> &'static str {
    match error {
        StoreError::Format { .. } => "ENGINE_STORE_FORMAT",
        StoreError::Denied(_) => "DEPLOY_PERMISSION",
        _ => LINEAGE_IMPORT_FAILED,
    }
}

/// Run `body` on the store of `backend`.
pub(crate) fn with_store<T>(
    backend: &Backend,
    body: impl FnOnce(&mut dyn Sessions) -> std::result::Result<T, &'static str>,
) -> std::result::Result<T, &'static str> {
    match backend {
        Backend::Sqlite(path) => {
            let mut store = flow_store::v2::SqliteStore::open(path).map_err(store_failed)?;
            body(&mut store)
        }
        Backend::Postgres { endpoint, schema } => {
            let mut store = PostgresStore::open_with(Profile::connector(endpoint), schema)
                .map_err(store_failed)?;
            body(&mut store)
        }
    }
}

fn session<T>(
    store: &mut dyn Sessions,
    intent: Intent,
    body: impl FnOnce(&mut dyn flow_store_api::read::Session) -> flow_store_api::StoreResult<T>,
) -> std::result::Result<T, &'static str> {
    read::session(store, intent, body).map_err(store_failed)
}

/// One object of a location: its name and size.
type Listed = (String, u64);

fn list(target: &Target) -> std::result::Result<Vec<Listed>, ()> {
    match target {
        Target::Directory(directory) => {
            let mut found = Vec::new();
            for entry in std::fs::read_dir(directory).map_err(|_| ())? {
                let entry = entry.map_err(|_| ())?;
                let Ok(name) = entry.file_name().into_string() else {
                    continue;
                };
                let Ok(metadata) = entry.metadata() else {
                    continue;
                };
                if name.starts_with('.')
                    || !metadata.file_type().is_file()
                    || !stored::valid_name(&name, stored::MAX_OBJECT_NAME)
                {
                    continue;
                }
                found.push((name, metadata.len()));
            }
            found.sort();
            found.truncate(MAX_OBJECTS);
            Ok(found)
        }
        Target::S3(store) => {
            let mut found: Vec<Listed> = Vec::new();
            loop {
                let after = found.last().map(|(name, _)| name.clone());
                let page = store
                    .list_named(after.as_deref(), LIST_PAGE)
                    .map_err(|_| ())?;
                let more = page.len() == LIST_PAGE as usize;
                found.extend(
                    page.into_iter()
                        .filter(|(name, _)| stored::valid_name(name, stored::MAX_OBJECT_NAME)),
                );
                if !more || found.len() >= MAX_OBJECTS {
                    break;
                }
            }
            found.truncate(MAX_OBJECTS);
            Ok(found)
        }
    }
}

fn read_object(target: &Target, name: &str) -> std::result::Result<Vec<u8>, ()> {
    match target {
        Target::Directory(directory) => {
            let file = std::fs::File::open(directory.join(name)).map_err(|_| ())?;
            let mut bytes = Vec::new();
            file.take(MAX_OBJECT_BYTES + 1)
                .read_to_end(&mut bytes)
                .map_err(|_| ())?;
            if bytes.len() as u64 > MAX_OBJECT_BYTES {
                return Err(());
            }
            Ok(bytes)
        }
        Target::S3(store) => destination::get(store, name, MAX_OBJECT_BYTES).map_err(|_| ()),
    }
}

/// Whether a directory object has a complete record past `consumed`: its
/// bytes from there hold a newline.
fn directory_tail_complete(directory: &Path, name: &str, consumed: u64) -> bool {
    let Ok(mut file) = std::fs::File::open(directory.join(name)) else {
        return true;
    };
    if file.seek(SeekFrom::Start(consumed)).is_err() {
        return true;
    }
    let mut tail = Vec::new();
    if file.take(MAX_OBJECT_BYTES).read_to_end(&mut tail).is_err() {
        return true;
    }
    tail.contains(&b'\n')
}

/// Whether a step would record anything for `imports`: an acknowledged
/// record is not projected yet, or an object of an import has new
/// complete records past its progress. An unreadable location or store
/// answers `true`, so the step records the failure.
pub(crate) fn pending(backend: &Backend, imports: &LineageImports) -> bool {
    with_store(backend, |store| {
        let raw = session(store, Intent::Read, stored::raw_count)?;
        if raw > 0 {
            return Ok(true);
        }
        for source in &imports.imports {
            let Ok(target) = destination::open(&source.location) else {
                return Ok(true);
            };
            let Ok(objects) = list(&target) else {
                return Ok(true);
            };
            let progress = session(store, Intent::Read, |s| stored::progress(s, &source.name))?;
            for (name, size) in objects {
                let consumed = progress
                    .iter()
                    .find(|row| row.object == name)
                    .map_or(0, |row| row.consumed);
                if size <= consumed {
                    continue;
                }
                match &target {
                    Target::Directory(directory) => {
                        if directory_tail_complete(directory, &name, consumed) {
                            return Ok(true);
                        }
                    }
                    Target::S3(_) => return Ok(true),
                }
            }
        }
        Ok(false)
    })
    .unwrap_or(true)
}

fn crash_after_raw() {
    if std::env::var(CRASH_ENV).as_deref() == Ok("after-raw") {
        std::process::exit(86);
    }
}

/// Project every acknowledged occurrence not projected yet.
fn project_pending(store: &mut dyn Sessions) -> std::result::Result<u64, &'static str> {
    let mut projected = 0;
    loop {
        let page = session(store, Intent::Read, |s| {
            stored::pending_projection(s, MAX_OCCURRENCE_PAGE)
        })?;
        if page.is_empty() {
            return Ok(projected);
        }
        let views: Vec<(i64, Option<String>)> = page
            .iter()
            .map(|row| {
                (
                    row.ordinal,
                    row.raw.as_deref().and_then(|raw| {
                        (row.kind != "invalid")
                            .then(|| import::project(raw))
                            .flatten()
                    }),
                )
            })
            .collect();
        session(store, Intent::Write, |s| {
            for (ordinal, projection) in &views {
                if stored::record_projection(s, *ordinal, projection.as_deref())? {
                    projected += 1;
                }
            }
            Ok(())
        })?;
    }
}

fn occurrence_of(bytes: &[u8], position: usize, length: usize) -> NewOccurrence {
    let raw = &bytes[position..position + length];
    let found = if length > MAX_RECORD_BYTES {
        Err(import::LINEAGE_IMPORT_RECORD_TOO_LARGE)
    } else {
        Ok(import::classify(raw))
    };
    let (kept, found) = match found {
        Ok(found) => (Some(raw.to_vec()), found),
        Err(code) => (
            None,
            import::Classified {
                kind: "invalid",
                error: Some(code.to_owned()),
                event_type: None,
                event_time: None,
                producer: None,
                run_id: None,
            },
        ),
    };
    NewOccurrence {
        position: position as u64,
        length: length as u64,
        sha256: blob_digest(raw),
        raw: kept,
        kind: found.kind,
        error: found.error,
        event_type: found.event_type,
        event_time: found.event_time,
        producer: found.producer,
        run_id: found.run_id,
    }
}

/// Read one object past its progress and acknowledge what it holds.
fn read_one(
    store: &mut dyn Sessions,
    source: &ImportSource,
    location: &str,
    target: &Target,
    name: &str,
    stored_progress: Option<(u64, String)>,
    report: &mut Json,
) -> std::result::Result<(), &'static str> {
    let Ok(bytes) = read_object(target, name) else {
        report["status"] = json!("unavailable");
        return Ok(());
    };
    let (start, start_digest) = stored_progress
        .clone()
        .unwrap_or_else(|| (0, blob_digest(b"")));
    if (bytes.len() as u64) < start {
        report["status"] = json!("truncated");
        return Ok(());
    }
    let start = usize::try_from(start).map_err(|_| LINEAGE_IMPORT_FAILED)?;
    if blob_digest(&bytes[..start]) != start_digest {
        report["status"] = json!("diverged");
        return Ok(());
    }
    let whole = matches!(target, Target::S3(_));
    let (found, consumed) = import::records(&bytes, start, whole);
    report["waiting_bytes"] = json!(bytes.len() - consumed);
    if consumed == start {
        report["status"] = json!(if bytes.len() > start {
            "waiting"
        } else {
            "current"
        });
        return Ok(());
    }
    let mut expect = stored_progress;
    let mut acknowledged = 0;
    let mut invalid = 0;
    let chunks: Vec<&[(usize, usize)]> = if found.is_empty() {
        vec![&[]]
    } else {
        found.chunks(MAX_ACK_RECORDS).collect()
    };
    let count = chunks.len();
    for (n, chunk) in chunks.into_iter().enumerate() {
        let through = if n + 1 == count {
            consumed
        } else {
            found[(n + 1) * MAX_ACK_RECORDS].0
        };
        let records: Vec<NewOccurrence> = chunk
            .iter()
            .map(|(position, length)| occurrence_of(&bytes, *position, *length))
            .collect();
        let prefix = blob_digest(&bytes[..through]);
        let ack = Acknowledgement {
            import: &source.name,
            object: name,
            location,
            expect: expect.as_ref().map(|(c, d)| (*c, d.as_str())),
            consumed: through as u64,
            prefix_sha256: &prefix,
            records: &records,
        };
        match read::session(store, Intent::Write, |s| stored::acknowledge(s, &ack)) {
            Ok(true) => {}
            Ok(false) => {
                report["status"] = json!("moved");
                break;
            }
            Err(StoreError::Conflict(_)) => {
                report["status"] = json!("relocated");
                return Ok(());
            }
            Err(error) => return Err(store_failed(error)),
        }
        crash_after_raw();
        acknowledged += records.len();
        invalid += records.iter().filter(|r| r.kind == "invalid").count();
        expect = Some((through as u64, prefix));
    }
    report["records"] = json!(acknowledged);
    report["invalid"] = json!(invalid);
    if report["status"].is_null() {
        report["status"] = json!(if consumed < bytes.len() {
            "waiting"
        } else {
            "advanced"
        });
    }
    Ok(())
}

/// One step over every applied import: the report, and the objects that
/// advanced as `IMPORT:OBJECT`.
pub(crate) fn step(
    store: &mut dyn Sessions,
    imports: &LineageImports,
) -> std::result::Result<(Json, Vec<String>), &'static str> {
    let recovered = project_pending(store)?;
    let mut reports = Vec::new();
    let mut advanced = Vec::new();
    for source in &imports.imports {
        let mut entry = json!({"import": source.name});
        let target = match destination::open(&source.location) {
            Ok(target) => target,
            Err(_) => {
                entry["status"] = json!("unavailable");
                reports.push(entry);
                continue;
            }
        };
        let location = target.describe();
        entry["location"] = json!(location);
        let Ok(objects) = list(&target) else {
            entry["status"] = json!("unavailable");
            reports.push(entry);
            continue;
        };
        let progress = session(store, Intent::Read, |s| stored::progress(s, &source.name))?;
        if progress.iter().any(|row| row.location != location) {
            entry["status"] = json!("relocated");
            reports.push(entry);
            continue;
        }
        let mut object_reports = Vec::new();
        for (name, size) in objects {
            let known = progress.iter().find(|row| row.object == name);
            let consumed = known.map_or(0, |row| row.consumed);
            let mut report = json!({"object": name, "size": size});
            if size == consumed && known.is_some() {
                continue;
            }
            if size < consumed {
                report["status"] = json!("truncated");
            } else {
                read_one(
                    store,
                    source,
                    &location,
                    &target,
                    &name,
                    known.map(|row| (row.consumed, row.prefix_sha256.clone())),
                    &mut report,
                )?;
            }
            if report["records"].as_u64().is_some_and(|n| n > 0) {
                // Reported as maintenance items: `IMPORT:OBJECT`, each `/`
                // of a key as `:`.
                let item = format!("{}:{}", source.name, name.replace('/', ":"));
                if flow_model::native_task::valid_key(&item)
                    && advanced.len() < flow_model::native_task::MAX_DISCOVERY_PAGE as usize
                {
                    advanced.push(item);
                }
            }
            object_reports.push(report);
        }
        let failed = object_reports.iter().any(|r| {
            matches!(
                r["status"].as_str(),
                Some("diverged" | "truncated" | "unavailable")
            )
        });
        entry["status"] = json!(if failed { "attention" } else { "read" });
        entry["objects"] = json!(object_reports);
        reports.push(entry);
    }
    let projected = project_pending(store)?;
    Ok((
        json!({
            "recovered_projections": recovered,
            "projected": projected,
            "imports": reports,
            "native_authority": false,
        }),
        advanced,
    ))
}

/// The worker's step: the objects that advanced, or a stable error code
/// when an import needs attention (unavailable, relocated, or an object
/// diverged or truncated), so the job records it.
pub(crate) fn job_step(
    backend: &Backend,
    imports: &LineageImports,
) -> std::result::Result<Vec<String>, String> {
    let (report, advanced) =
        with_store(backend, |store| step(store, imports)).map_err(str::to_owned)?;
    if let Some(code) = attention(&report) {
        return Err(code.to_owned());
    }
    Ok(advanced)
}

/// The code of the first import that needs attention.
fn attention(report: &Json) -> Option<&'static str> {
    for entry in report["imports"].as_array().into_iter().flatten() {
        match entry["status"].as_str() {
            Some("unavailable") => return Some(LINEAGE_IMPORT_UNAVAILABLE),
            Some("relocated") => return Some(LINEAGE_IMPORT_RELOCATED),
            Some("attention") => {
                let objects = entry["objects"].as_array().into_iter().flatten();
                return Some(if objects.clone().any(|o| o["status"] == "unavailable") {
                    LINEAGE_IMPORT_UNAVAILABLE
                } else {
                    LINEAGE_IMPORT_DIVERGED
                });
            }
            _ => {}
        }
    }
    None
}

fn occurrence_json(row: &Occurrence, raw: bool) -> Json {
    let mut out = json!({
        "id": row.id(),
        "ordinal": row.ordinal,
        "object": row.object,
        "position": row.position,
        "length": row.length,
        "sha256": row.sha256,
        "kind": row.kind,
        "error": row.error,
        "event_type": row.event_type,
        "event_time": row.event_time,
        "producer": row.producer,
        "run": row.run_id,
        "state": row.state,
        "imported_at_ms": row.imported_at_ms,
        "projected_at_ms": row.projected_at_ms,
    });
    if raw {
        match row.raw.as_deref().map(std::str::from_utf8) {
            Some(Ok(text)) => out["raw"] = json!(text),
            Some(Err(_)) => {
                out["raw_hex"] = json!(
                    row.raw
                        .as_deref()
                        .unwrap_or_default()
                        .iter()
                        .map(|b| format!("{b:02x}"))
                        .collect::<String>()
                );
            }
            None => out["raw"] = Json::Null,
        }
    }
    out
}

fn location_json(source: &ImportSource) -> Json {
    match &source.location {
        flow_engine::destination::Location::Directory(directory) => json!(directory),
        flow_engine::destination::Location::S3(s3) => {
            if s3.prefix.is_empty() {
                json!(format!("s3://{}", s3.bucket))
            } else {
                json!(format!("s3://{}/{}", s3.bucket, s3.prefix))
            }
        }
    }
}

fn applied(profile: &Profile) -> Result<Option<LineageImports>> {
    let status = with_profile!(profile, |engine| engine.maintenance().map_err(engine_error))?;
    Ok(status.imports)
}

fn failed(code: &'static str) -> Error {
    refused(code, "the lineage import could not be read or recorded")
}

struct Args {
    positional: Vec<String>,
    after: Option<i64>,
    limit: Option<u32>,
    raw: bool,
}

fn split(args: Vec<OsString>, count: usize, show: bool) -> Result<Args> {
    let mut out = Args {
        positional: Vec::new(),
        after: None,
        limit: None,
        raw: false,
    };
    let mut args = args
        .into_iter()
        .map(|arg| arg.into_string().map_err(|_| Error::Usage));
    let mut json_seen = false;
    while let Some(arg) = args.next().transpose()? {
        match arg.as_str() {
            "--json" if !std::mem::replace(&mut json_seen, true) => {}
            "--raw" if show && !std::mem::replace(&mut out.raw, true) => {}
            "--after" if show && out.after.is_none() => {
                out.after = Some(
                    args.next()
                        .transpose()?
                        .and_then(|v| v.parse().ok())
                        .ok_or(Error::Usage)?,
                );
            }
            "--limit" if show && out.limit.is_none() => {
                out.limit = Some(
                    args.next()
                        .transpose()?
                        .and_then(|v| v.parse().ok())
                        .filter(|n| (1..=MAX_OCCURRENCE_PAGE).contains(n))
                        .ok_or(Error::Usage)?,
                );
            }
            other if !other.starts_with("--") && out.positional.len() < count => {
                out.positional.push(arg);
            }
            _ => return Err(Error::Usage),
        }
    }
    if out.positional.len() != count {
        return Err(Error::Usage);
    }
    Ok(out)
}

/// `rflow lineage imports VERB ...`: `args` follows `imports`.
pub(super) fn command(args: Vec<OsString>) -> Result<u8> {
    let (chosen, mut args) = super::profile_args(args)?;
    if args.is_empty() {
        return Err(Error::Usage);
    }
    let verb = args.remove(0).into_string().map_err(|_| Error::Usage)?;
    let profile = |chosen: Option<Profile>| match chosen {
        Some(profile) => Ok(profile),
        None => Profile::load(&Profile::locate(None, None)?),
    };
    let response = match verb.as_str() {
        "list" => {
            split(args, 0, false)?;
            let profile = profile(chosen)?;
            let applied = applied(&profile)?;
            let counts = with_store(&profile.backend, |store| {
                session(store, Intent::Read, stored::imports)
            })
            .map_err(failed)?;
            let mut names: Vec<String> = counts.iter().map(|c| c.import.clone()).collect();
            for source in applied.iter().flat_map(|a| &a.imports) {
                if !names.contains(&source.name) {
                    names.push(source.name.clone());
                }
            }
            names.sort();
            let imports: Vec<Json> = names
                .iter()
                .map(|name| {
                    let source = applied
                        .iter()
                        .flat_map(|a| &a.imports)
                        .find(|s| &s.name == name);
                    let count = counts.iter().find(|c| &c.import == name);
                    json!({
                        "name": name,
                        "applied": source.is_some(),
                        "location": source.map(location_json),
                        "read_location": count.map(|c| c.location.clone()),
                        "objects": count.map_or(0, |c| c.objects),
                        "consumed_bytes": count.map_or(0, |c| c.consumed),
                        "occurrences": count.map_or(0, |c| c.occurrences),
                        "invalid": count.map_or(0, |c| c.invalid),
                        "raw": count.map_or(0, |c| c.raw),
                    })
                })
                .collect();
            json!({
                "version": 1,
                "deployment": profile.describe(),
                "imports": imports,
            })
        }
        "show" => {
            let args = split(args, 1, true)?;
            let name = args.positional[0].clone();
            let limit = args.limit.unwrap_or(SHOW_PAGE);
            let profile = profile(chosen)?;
            let applied = applied(&profile)?;
            let source = applied
                .iter()
                .flat_map(|a| &a.imports)
                .find(|s| s.name == name)
                .cloned();
            let (progress, page, all) = with_store(&profile.backend, |store| {
                session(store, Intent::Read, |s| {
                    let progress = stored::progress(s, &name)?;
                    let page = stored::occurrences(s, &name, args.after, limit, args.raw)?;
                    let mut all = Vec::new();
                    loop {
                        let after = all.last().map(|row: &Occurrence| row.ordinal);
                        let more =
                            stored::occurrences(s, &name, after, MAX_OCCURRENCE_PAGE, false)?;
                        let done = more.len() < MAX_OCCURRENCE_PAGE as usize;
                        all.extend(more);
                        if done {
                            break;
                        }
                    }
                    Ok((progress, page, all))
                })
            })
            .map_err(failed)?;
            if source.is_none() && progress.is_empty() {
                return Err(refused(
                    LINEAGE_IMPORT_UNKNOWN,
                    format!(
                        "no lineage import {name} in this deployment; see `rflow lineage imports list`"
                    ),
                ));
            }
            let ids: Vec<String> = all.iter().map(Occurrence::id).collect();
            let projected: Vec<Projected<'_>> = all
                .iter()
                .zip(&ids)
                .filter_map(|(row, id)| {
                    row.projection.as_deref().map(|projection| Projected {
                        id: id.clone(),
                        ordinal: row.ordinal,
                        projection,
                    })
                })
                .collect();
            json!({
                "version": 1,
                "deployment": profile.describe(),
                "import": name,
                "applied": source.is_some(),
                "location": source.as_ref().map(location_json),
                "objects": progress.iter().map(|row| json!({
                    "object": row.object,
                    "location": row.location,
                    "consumed_bytes": row.consumed,
                    "prefix_sha256": row.prefix_sha256,
                    "records": row.records,
                    "changed_at_ms": row.changed_at_ms,
                })).collect::<Vec<_>>(),
                "occurrences": page.iter().map(|row| occurrence_json(row, args.raw)).collect::<Vec<_>>(),
                "next_after": (page.len() == limit as usize)
                    .then(|| page.last().map(|row| row.ordinal)).flatten(),
                "claims": import::claims(&projected),
            })
        }
        "step" => {
            split(args, 0, false)?;
            let profile = profile(chosen)?;
            let Some(imports) = applied(&profile)? else {
                return Err(refused(
                    LINEAGE_IMPORT_NONE,
                    "the applied project declares no lineage.imports",
                ));
            };
            let (mut report, _) =
                with_store(&profile.backend, |store| step(store, &imports)).map_err(failed)?;
            report["version"] = json!(1);
            report["deployment"] = profile.describe();
            write_response(&report)?;
            return Ok(if attention(&report).is_some() { 1 } else { 0 });
        }
        _ => return Err(Error::Usage),
    };
    write_response(&response)?;
    Ok(0)
}
