//! Owner-provisioned observation metadata, independent of launch authority.

use super::{CONFIG, private_directory};
use crate::private_operator_config::{read_private_config, read_private_file};
use flow_model::{
    Error, identity,
    native_task::{Deployment, InvocationId},
};
use flow_store::native_task::local_preview;
use serde::{Deserialize, Serialize};
use std::path::PathBuf;

const REFUSED: Error = Error("NAMED_OPERATOR_REFERENCE_REFUSED");
const LIMIT: u64 = 16 * 1024;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Selector {
    version: u8,
    name: String,
    native_db: PathBuf,
    binding_digest: String,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Retained {
    version: u8,
    name: String,
    binding: Binding,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Binding {
    pub deployment: Deployment,
    pub producer: InvocationId,
    pub consumer: InvocationId,
}

pub(super) fn valid_name(name: &str) -> bool {
    name.len() <= 64
        && name.starts_with(|c: char| c.is_ascii_lowercase() || c.is_ascii_digit())
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'-' | b'_'))
}

pub(super) fn resolve(name: &str, uid: u32) -> Result<(PathBuf, Binding), Error> {
    if !valid_name(name) {
        return Err(REFUSED);
    }
    // Fixed for this installation, independent of argv[0], cwd, and the
    // environment. The request's name is compared, never used as a path.
    let image = std::env::current_exe().map_err(|_| CONFIG)?;
    let root = image.parent().ok_or(CONFIG)?.join(".named-status");
    private_directory(&root, uid)?;
    let selector: Selector =
        read_private_config(&root.join("reference.json"), uid, LIMIT).map_err(|_| CONFIG)?;
    if selector.version != 1 || selector.name != name || !selector.native_db.is_absolute() {
        return Err(REFUSED);
    }

    // This is neither the current approval nor the create-once redemption
    // marker. The owner seals the original binding at provisioning, before
    // any claim; there is no fallback to a launch record or a database scan.
    let binding = read_binding(name, uid, &selector.native_db, &selector.binding_digest)?;
    Ok((selector.native_db, binding))
}

pub(super) fn read_binding(
    name: &str,
    uid: u32,
    db: &std::path::Path,
    digest: &str,
) -> Result<Binding, Error> {
    let mut path = db.as_os_str().to_owned();
    path.push(".named-retained.json");
    let raw = read_private_file(&PathBuf::from(path), uid, LIMIT).map_err(|_| REFUSED)?;
    if identity::blob_digest(&raw) != digest {
        return Err(REFUSED);
    }
    let retained: Retained = serde_json::from_slice(&raw).map_err(|_| REFUSED)?;
    // Typed parsing rejects duplicate known fields. Also reject additions
    // inside the shared native IDs, which intentionally allow extra keys.
    let shape: serde_json::Value = serde_json::from_slice(&raw).map_err(|_| REFUSED)?;
    if retained.version != 1
        || retained.name != name
        || retained.binding.deployment.namespace != local_preview::NAMESPACE
        || shape != serde_json::to_value(&retained).map_err(|_| REFUSED)?
    {
        return Err(REFUSED);
    }
    Ok(retained.binding)
}
