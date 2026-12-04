//! One execution selected by the owner of this local installation.
use super::{private_directory, read_private_file, reference};
use flow_model::{Error, identity};
use serde::Deserialize;
use std::path::PathBuf;

const REFUSED: Error = Error("NAMED_OPERATOR_LAUNCH_SELECTION_REFUSED");
const LIMIT: u64 = 16 * 1024;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Selector {
    version: u8,
    name: String,
    owner_uid: u32,
    native_db: PathBuf,
    binding_digest: String,
    config: PathBuf,
}

pub(super) struct Selection {
    selector: Selector,
    path: PathBuf,
    raw: Vec<u8>,
    pub(super) binding: reference::Binding,
}

impl Selection {
    pub(super) fn resolve(name: &str) -> Result<Self, Error> {
        let uid = rustix::process::geteuid().as_raw();
        if !reference::valid_name(name) || rustix::process::getuid().as_raw() != uid {
            return Err(REFUSED);
        }
        // Neither argv[0] nor the caller's cwd/name/environment chooses a
        // directory. This only admits the owner of this local deployment.
        let image = std::env::current_exe().map_err(|_| REFUSED)?;
        if !image.ends_with("flow_sdk/_bin/flow-local") {
            return Err(REFUSED);
        }
        let root = image.parent().ok_or(REFUSED)?.join(".named-launch");
        private_directory(&root, uid).map_err(|_| REFUSED)?;
        let path = root.join("reference.json");
        let raw = read_private_file(&path, uid, LIMIT).map_err(|_| REFUSED)?;
        let selector: Selector = serde_json::from_slice(&raw).map_err(|_| REFUSED)?;
        if selector.version != 1
            || selector.name != name
            || selector.owner_uid != uid
            || !selector.native_db.is_absolute()
            || !selector.config.is_absolute()
        {
            return Err(REFUSED);
        }
        super::private_database(&selector.native_db, uid).map_err(|_| REFUSED)?;
        let binding = Self::read_binding(&selector)?;
        Ok(Self {
            selector,
            path,
            raw,
            binding,
        })
    }

    fn read_binding(selector: &Selector) -> Result<reference::Binding, Error> {
        reference::read_binding(
            &selector.name,
            selector.owner_uid,
            &selector.native_db,
            &selector.binding_digest,
        )
        .map_err(|_| REFUSED)
    }

    pub(super) fn config(&self) -> &std::path::Path {
        &self.selector.config
    }

    pub(super) fn database(&self) -> &std::path::Path {
        &self.selector.native_db
    }

    pub(super) fn digest(&self) -> String {
        identity::blob_digest(&self.raw)
    }

    pub(super) fn check_current(&self) -> Result<(), Error> {
        let uid = self.selector.owner_uid;
        private_directory(self.path.parent().ok_or(REFUSED)?, uid).map_err(|_| REFUSED)?;
        if read_private_file(&self.path, uid, LIMIT).map_err(|_| REFUSED)? != self.raw {
            return Err(REFUSED);
        }
        // Match the exact bytes sealed by the launch selector, not the
        // mutable/passive inspect selector or the redemption marker.
        Self::read_binding(&self.selector)?;
        Ok(())
    }
}
