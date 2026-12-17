use super::{Capture, Snapshot, endpoint_id, project};
use crate::private_operator_config::read_private_config;
use flow_model::{Error, observation::indexed::TransformSelection};
use flow_runtime::operator_recovery::unix_inbox::trusted_parents;
use flow_store::native_task::history_scope::UnregisteredGuard;
use serde_json::{Value, json};
use std::{
    ffi::OsStr,
    fs,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
};

const REFUSED: Error = Error("CATALOG_TRANSFORM_REFUSED");
const MARKER: &str = ".rustflow-observed-transform";

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Scope {
    workspace_id: String,
    incarnation: String,
    catalog_intent: String,
    source_intent: String,
    source_id: String,
    source_registration_record_id: String,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Policy {
    policy: String,
    output: PathBuf,
    scope: Scope,
    as_of_cut: String,
    selection: TransformSelection,
}

fn private_output(path: &Path, uid: u32) -> Result<(), Error> {
    trusted_parents(path, uid).map_err(|_| REFUSED)?;
    let metadata = fs::symlink_metadata(path).map_err(|_| REFUSED)?;
    if !metadata.is_dir() || metadata.uid() != uid || metadata.mode() & 0o077 != 0 {
        return Err(REFUSED);
    }
    Ok(())
}

pub(super) fn capture(
    workspace: &OsStr,
    catalog: &OsStr,
    source: &OsStr,
    policy_file: &Path,
    destination: &Path,
) -> Result<Capture, Error> {
    let uid = rustix::process::geteuid().as_raw();
    let policy: Policy = read_private_config(policy_file, uid, 4096).map_err(|_| REFUSED)?;
    let catalog = catalog.to_str().ok_or(REFUSED)?;
    let source = source.to_str().ok_or(REFUSED)?;
    if policy.policy != "exact-observed-transform/1"
        || policy.output != destination
        || policy.scope.catalog_intent != catalog
        || policy.scope.source_intent != source
    {
        return Err(REFUSED);
    }
    private_output(destination, uid)?;
    let workspace = Path::new(workspace);
    let profile = crate::observation_local_profile::load(workspace)?;
    let snapshot = Snapshot::open(workspace, &profile)?;
    let value = snapshot.indexed_lineage_transform(
        catalog,
        source,
        &policy.as_of_cut,
        &policy.selection,
    )?;
    let mut capture = project(&value)?;
    if capture.cut["scope"] != json!(policy.scope) {
        return Err(REFUSED);
    }
    let [namespace, name] = &policy.selection.target;
    let target = endpoint_id(
        &capture.cut["scope"],
        &json!(["DATASET", namespace, name, null, null]),
    )?;
    let node = capture.nodes.get_mut(&target).ok_or(REFUSED)?;
    let body = &value["transform"]["body"];
    if !node.upstream.iter().any(|row| {
        row["evidence_id"] == policy.selection.occurrence && row["at"] == body["event_time"]
    }) {
        return Err(REFUSED);
    }
    let pin = json!({"target":target,"occurrence":policy.selection.occurrence,
        "payload_digest":policy.selection.payload_digest,"receipt":value["transform"]["receipt"]});
    node.transform = Some(json!({"as_of_cut":capture.cut["as_of_cut"],"pin":pin,"body":body}));
    capture.cut["transform"] = pin;
    Ok(capture)
}

// The ordinary publisher holds its destination lock here. A failed opted-in
// publication cannot leave unreferenced private pages in a reusable public root.
pub(crate) fn reserve_transform_output(
    destination: &Path,
    guard: &UnregisteredGuard,
    root: &Value,
) -> Result<(), Error> {
    let marker = destination.join(MARKER);
    if root["observation"].get("transform").is_some() {
        private_output(destination, rustix::process::geteuid().as_raw())?;
        guard.require_empty().map_err(|_| REFUSED)?;
        super::super::create_file(&marker, b"exact-observed-transform/1\n")?;
        super::super::sync_dir(destination)?;
    } else {
        match fs::symlink_metadata(marker) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => (),
            _ => return Err(REFUSED),
        }
    }
    Ok(())
}
