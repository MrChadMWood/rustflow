//! Compaction and pinned reads of an execution-engine deployment's outcome
//! history (`rflow history compact-engine` and `rflow history read-engine`,
//! `PROTOCOLS.md` section 5, "Readers and compaction").
//!
//! ```text
//! DIR/outcomes-<hex>.parquet, DIR/layout-<hex>.json   one pack of 2–4 batches
//! ```
//!
//! `compact` packs the oldest acknowledged outcome batches that no pack
//! holds, two to four at a time: it reads each from its original files,
//! checked against the batch's acknowledged manifest pin (so a batch whose
//! run retention has since removed is packed from its files), writes one
//! Parquet file holding each batch as a row group and a layout embedding
//! each original manifest, verifies both before linking them without
//! replacing a file, and only then publishes the pack as the next
//! generation in the store ([`flow_store_api::history::packs`]), which the
//! store refuses unless the generation is still the one read and every
//! member still unpacked. An open reservation is never packed, so an export
//! recovering it acknowledges its original files. Compaction deletes no
//! file: every original batch stays where a reader pinned to an earlier
//! generation, a run manifest or an export recovery finds it. The same
//! batches give the same bytes, so a compaction stopped after either link
//! or before its reply is completed or found done by the next one.
//!
//! `read` pins one generation (by default the current one) in one read
//! session, then reads one page of acknowledged batches: a batch packed at
//! or below the pin from its pack, checked against every member's
//! acknowledged pin, any other from its original files, checked against
//! its pin. No directory listing is read.
//!
//! Test hooks: `RUSTFLOW_HISTORY_CRASH` `after-pack-data`, `after-pack-layout`
//! or `after-pack-publish` exits with status 86 after the pack's Parquet
//! link, after its layout link, or after the generation commits;
//! `RUSTFLOW_HISTORY_PAUSE=reader-pinned` makes `read` read the FIFO named
//! by `RUSTFLOW_HISTORY_PAUSE_FIFO` to its end once it has pinned its
//! generation, before it opens any file.

use super::destination::Target;
use super::history_export::CRASH_ENV;
use flow_model::Error;
use flow_model::native_history::{ObjectPin, OutcomeBatch, OutcomeEvent};
use flow_store::native_history::HistoryArchive;
use flow_store_api::history::packs::{self, AcknowledgedBatch, MAX_PACK_BATCHES, PackRow};
use flow_store_api::read::{self, Sessions};
use flow_store_api::{Intent, StoreError};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::path::Path;

const PAUSE_ENV: &str = "RUSTFLOW_HISTORY_PAUSE";
const PAUSE_FIFO_ENV: &str = "RUSTFLOW_HISTORY_PAUSE_FIFO";
/// Most packs one compaction publishes before it returns.
const MAX_PACKS: usize = 1024;
/// Default and most batches one read returns.
pub(crate) const DEFAULT_READ_PAGE: u32 = 64;
pub(crate) const MAX_READ_PAGE: u32 = 256;

const FAILED: Error = Error("HISTORY_EXPORT_FAILED");
const ARCHIVE: Error = Error("HISTORY_ARCHIVE_FAILED");
const DIVERGED: Error = Error("HISTORY_BATCH_DIVERGED");
const MISSING: Error = Error("HISTORY_BATCH_UNAVAILABLE");
const UNSUPPORTED: Error = Error("HISTORY_COMPACTION_UNSUPPORTED");
const UNKNOWN: Error = Error("HISTORY_GENERATION_UNKNOWN");

fn store_error(error: StoreError) -> Error {
    match error {
        StoreError::Format { .. } => Error("ENGINE_STORE_FORMAT"),
        _ => FAILED,
    }
}

fn crash_point(point: &str) {
    if std::env::var_os(CRASH_ENV).is_some_and(|value| value == point) {
        std::process::exit(86);
    }
}

fn pause_point(point: &str) -> Result<(), Error> {
    if std::env::var_os(PAUSE_ENV).is_some_and(|value| value == point) {
        let fifo = std::env::var_os(PAUSE_FIFO_ENV).ok_or(Error("INVALID_ARGUMENTS"))?;
        std::fs::read(fifo).map_err(|_| Error("INVALID_ARGUMENTS"))?;
    }
    Ok(())
}

/// The archive directory; packs are written and read only in a directory.
fn directory(archive: &Target) -> Result<&Path, Error> {
    match archive {
        Target::Directory(path) => Ok(path),
        Target::S3(_) => Err(UNSUPPORTED),
    }
}

/// `UNAVAILABLE` when the archive holds no file `name`, else `other`.
fn absent_or(root: &Path, name: &str, other: Error) -> Error {
    match root.join(name).symlink_metadata() {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => MISSING,
        _ => other,
    }
}

/// Why an original batch did not read: `UNAVAILABLE` when its manifest, or
/// the Parquet file the manifest in place names, is absent, else
/// `DIVERGED`.
fn original_error(root: &Path, manifest: &ObjectPin) -> Error {
    if absent_or(root, &manifest.path, DIVERGED) == MISSING {
        return MISSING;
    }
    std::fs::read(root.join(&manifest.path))
        .ok()
        .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
        .and_then(|m| m["parquet"]["path"].as_str().map(str::to_owned))
        .filter(|parquet| !parquet.contains('/'))
        .map_or(DIVERGED, |parquet| absent_or(root, &parquet, DIVERGED))
}

fn pin_json(pin: &ObjectPin) -> Value {
    json!({"path": pin.path, "sha256": pin.sha256, "size": pin.size})
}

fn event_json(event: &OutcomeEvent) -> Value {
    json!({
        "event": event.event_id,
        "run": event.invocation.run,
        "task": event.invocation.task,
        "epoch": event.epoch,
        "succeeded": event.succeeded,
        "outcome_digest": event.outcome_digest,
    })
}

/// Pack every run of at least two acknowledged unpacked outcome batches,
/// up to [`MAX_PACK_BATCHES`] at a time, oldest first, each published as
/// the next generation.
pub(crate) fn compact(
    store: &mut dyn Sessions,
    backend: &str,
    archive: &Target,
) -> Result<Value, Error> {
    let root = directory(archive)?;
    let opened = HistoryArchive::open(root).map_err(|_| ARCHIVE)?;
    let mut published = Vec::new();
    let mut conflicts = 0;
    while published.len() < MAX_PACKS {
        let (expected, members) = read::session(store, Intent::Read, |session| {
            Ok((
                packs::generation(session)?,
                packs::unpacked(session, MAX_PACK_BATCHES)?,
            ))
        })
        .map_err(store_error)?;
        if members.len() < packs::MIN_PACK_BATCHES {
            break;
        }
        let batches = members
            .iter()
            .map(|member| {
                opened
                    .read_acknowledged_batch(&member.batch, &member.manifest)
                    .map_err(|_| original_error(root, &member.manifest))
            })
            .collect::<Result<Vec<OutcomeBatch>, Error>>()?;
        let references = opened
            .pack_acknowledged(&batches, |link| match link {
                1 => crash_point("after-pack-data"),
                _ => crash_point("after-pack-layout"),
            })
            .map_err(|_| ARCHIVE)?;
        let generation = read::session(store, Intent::Write, |session| {
            packs::publish_pack(
                session,
                expected,
                &references.layout,
                &references.parquet,
                &members,
            )
        });
        let generation = match generation {
            Ok(generation) => generation,
            // Another compactor published first: read again.
            Err(StoreError::Conflict(_)) if conflicts < MAX_PACKS => {
                conflicts += 1;
                continue;
            }
            Err(error) => return Err(store_error(error)),
        };
        crash_point("after-pack-publish");
        let mut ids: Vec<&str> = members.iter().map(|m| m.batch.as_str()).collect();
        ids.sort_unstable();
        published.push(json!({
            "generation": generation,
            "layout": pin_json(&references.layout),
            "parquet": pin_json(&references.parquet),
            "batches": ids,
        }));
    }
    let (generation, unpacked) = read::session(store, Intent::Read, |session| {
        Ok((
            packs::generation(session)?,
            packs::unpacked(session, MAX_PACK_BATCHES)?.len(),
        ))
    })
    .map_err(store_error)?;
    Ok(json!({
        "schema": "rustflow.engine-history-compact/1",
        "backend": backend,
        "archive": archive.describe(),
        "generation": generation,
        "packs": published,
        "unpacked": unpacked,
    }))
}

/// What one pinned read session saw.
struct Pinned {
    generation: i64,
    current: i64,
    page: Vec<AcknowledgedBatch>,
    more: bool,
    /// For each pack holding a batch of the page: the pack and every
    /// member's acknowledged pin, by batch id.
    packs: BTreeMap<i64, (PackRow, Vec<ObjectPin>)>,
    /// The pack generation holding each batch of the page, if any.
    packed: BTreeMap<String, i64>,
    open: Option<String>,
}

/// Read one page of at most `limit` acknowledged outcome batches after
/// `after` as of generation `generation` (by default the current one).
pub(crate) fn read(
    store: &mut dyn Sessions,
    backend: &str,
    archive: &Target,
    generation: Option<i64>,
    after: Option<&str>,
    limit: u32,
) -> Result<Value, Error> {
    let root = directory(archive)?;
    let pinned = read::session(store, Intent::Read, |session| {
        let current = packs::generation(session)?;
        let generation = generation.unwrap_or(current);
        if !(0..=current).contains(&generation) {
            return Ok(None);
        }
        let mut page = packs::acknowledged(session, after, limit as usize + 1)?;
        let more = page.len() > limit as usize;
        page.truncate(limit as usize);
        let mut found = BTreeMap::new();
        let mut packed = BTreeMap::new();
        for batch in &page {
            let Some(pack) = packs::pack_of(session, &batch.batch, generation)? else {
                continue;
            };
            packed.insert(batch.batch.clone(), pack.generation);
            if found.contains_key(&pack.generation) {
                continue;
            }
            let acks = pack
                .batches
                .iter()
                .map(|id| {
                    packs::acknowledged_batch(session, id)?
                        .map(|member| member.manifest)
                        .ok_or_else(|| {
                            StoreError::Corrupt("packed batch is not acknowledged".into())
                        })
                })
                .collect::<Result<Vec<_>, _>>()?;
            found.insert(pack.generation, (pack, acks));
        }
        Ok(Some(Pinned {
            generation,
            current,
            page,
            more,
            packs: found,
            packed,
            open: packs::open_batch(session)?,
        }))
    })
    .map_err(store_error)?
    .ok_or(UNKNOWN)?;
    pause_point("reader-pinned")?;
    let opened = HistoryArchive::open(root).map_err(|_| absent_or(root, ".", ARCHIVE))?;
    let mut groups: BTreeMap<String, Vec<OutcomeEvent>> = BTreeMap::new();
    for (pack, acks) in pinned.packs.values() {
        let rows = opened.read_pinned_pack(&pack.layout, acks).map_err(|_| {
            let missing = [&pack.layout, &pack.parquet]
                .iter()
                .any(|pin| absent_or(root, &pin.path, DIVERGED) == MISSING);
            if missing { MISSING } else { DIVERGED }
        })?;
        for group in rows {
            groups.insert(group.manifest.batch_id, group.events);
        }
    }
    let mut batches = Vec::with_capacity(pinned.page.len());
    for batch in &pinned.page {
        let (events, from) = match pinned.packed.get(&batch.batch) {
            Some(generation) => {
                let (pack, _) = &pinned.packs[generation];
                let events = groups.get(&batch.batch).ok_or(DIVERGED)?;
                (
                    events.as_slice().to_vec(),
                    json!({"kind": "pack", "generation": generation,
                        "layout": pin_json(&pack.layout), "parquet": pin_json(&pack.parquet)}),
                )
            }
            None => {
                let (manifest, events) = opened
                    .read_pinned_batch(&batch.manifest)
                    .ok()
                    .filter(|(manifest, _)| manifest.batch_id == batch.batch)
                    .ok_or_else(|| original_error(root, &batch.manifest))?;
                (
                    events,
                    json!({"kind": "batch", "parquet": pin_json(&manifest.parquet)}),
                )
            }
        };
        batches.push(json!({
            "batch": batch.batch,
            "incarnation": batch.incarnation,
            "manifest": pin_json(&batch.manifest),
            "read_from": from,
            "events": events.iter().map(event_json).collect::<Vec<_>>(),
        }));
    }
    Ok(json!({
        "schema": "rustflow.engine-history-read/1",
        "backend": backend,
        "archive": archive.describe(),
        "generation": pinned.generation,
        "current_generation": pinned.current,
        "batches": batches,
        "next": if pinned.more { pinned.page.last().map(|b| b.batch.clone()) } else { None },
        "open_batch": pinned.open,
    }))
}
