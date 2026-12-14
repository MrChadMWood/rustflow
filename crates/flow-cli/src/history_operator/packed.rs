//! Explicit bounded archive compaction and detached exact-run inspection.
use super::{CONFIG, Profile, acquire, read_private_config, trusted_parents, valid_key};
use flow_model::{Error, native_history::ObjectPin};
use flow_store::native_history::{HistoryArchive, MAX_PACK_BATCHES};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{ffi::OsString, path::Path};

const SELECTION: Error = Error("INVALID_HISTORY_PACK_SELECTION");
const ACKS: Error = Error("INVALID_HISTORY_PACK_ACKS");

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AckPins {
    manifests: Vec<ObjectPin>,
}

pub(super) fn read_acks(path: &Path, uid: u32, max: usize) -> Result<Vec<ObjectPin>, Error> {
    let pins: AckPins = read_private_config(path, uid, 2048).map_err(|_| ACKS)?;
    if !(2..=max).contains(&pins.manifests.len()) {
        return Err(ACKS);
    }
    Ok(pins.manifests)
}

pub(super) fn pack(args: &[OsString], two_only: bool) -> Result<Value, Error> {
    let [profile, acks] = args else {
        return Err(SELECTION);
    };
    let uid = rustix::process::geteuid().as_raw();
    let acks = read_acks(
        Path::new(acks),
        uid,
        if two_only { 2 } else { MAX_PACK_BATCHES },
    )?;
    let (paths, deployment, scope) = Profile::read(Path::new(profile))?.authority();
    let mut guard = acquire(paths, &deployment, &scope.ok_or(CONFIG)?)?;
    let packed = guard
        .pack_history(&acks)
        .map_err(|_| Error("HISTORY_PACK_UNCONFIRMED"))?;
    Ok(json!({"status": "packed", "layout": packed.layout, "parquet": packed.parquet}))
}

pub(super) fn inspect(args: &[OsString]) -> Result<Value, Error> {
    let [archive, layout, acks, flag, run] = args else {
        return Err(SELECTION);
    };
    if flag != "--run" {
        return Err(SELECTION);
    }
    let run = run.to_str().filter(|run| valid_key(run)).ok_or(SELECTION)?;
    let uid = rustix::process::geteuid().as_raw();
    let layout: ObjectPin = read_private_config(Path::new(layout), uid, 1024)
        .map_err(|_| Error("INVALID_HISTORY_LAYOUT_PIN"))?;
    let acks = read_acks(Path::new(acks), uid, MAX_PACK_BATCHES)?;
    let archive = Path::new(archive);
    let unavailable = Error("HISTORY_PACK_UNAVAILABLE");
    trusted_parents(archive, uid).map_err(|_| unavailable)?;
    let mut groups = HistoryArchive::open(archive)
        .and_then(|archive| archive.read_pinned_pack(&layout, &acks))
        .map_err(|_| unavailable)?;
    for group in &mut groups {
        group.events.retain(|event| event.invocation.run == run);
    }
    let status = if groups.iter().all(|group| group.events.is_empty()) {
        "no_match"
    } else {
        "verified"
    };
    Ok(json!({
        "format": "rustflow.history-pack-inspection/1",
        "status": status,
        "layout": layout,
        "run": run,
        "groups": groups.into_iter().map(|group| json!({
            "batch_id": group.manifest.batch_id,
            "namespace": group.manifest.namespace,
            "reserved_incarnation": group.manifest.reserved_incarnation,
            "batch_member_count": group.manifest.member_ids.len(),
            "events": group.events,
        })).collect::<Vec<_>>(),
    }))
}
