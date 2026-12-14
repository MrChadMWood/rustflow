//! An owner-pinned continuation over existing immutable history packs.
use crate::private_operator_config::read_private_file;
use flow_model::{
    Error, identity::blob_digest, native_history::ObjectPin, native_task::valid_digest,
};
use flow_store::native_history::ordered_pack_acks;
use serde::Deserialize;
use std::path::Path;

const INVALID: Error = Error("HISTORY_PACK_PAGE_UNAVAILABLE");
const MAX_PAGE_BYTES: u64 = 2048;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PackPage {
    version: u8,
    pub(super) manifests: Vec<ObjectPin>,
    pub(super) next: Option<String>,
}

impl PackPage {
    pub(super) fn open(directory: &Path, id: &str, uid: u32) -> Result<Self, Error> {
        let current = Self::read(directory, id, uid)?;
        if let Some(next) = &current.next {
            // ACKs ascend across every followed link, so a continuation
            // cannot loop back or repeat an ACK from an earlier page.
            let successor = Self::read(directory, next, uid)?;
            if current.manifests.last().ok_or(INVALID)?.path
                >= successor.manifests.first().ok_or(INVALID)?.path
            {
                return Err(INVALID);
            }
        }
        Ok(current)
    }

    fn read(directory: &Path, id: &str, uid: u32) -> Result<Self, Error> {
        if !directory.is_absolute() || !valid_digest(id) {
            return Err(INVALID);
        }
        let path = directory.join(format!("page-{}.json", &id[7..]));
        let bytes = read_private_file(&path, uid, MAX_PAGE_BYTES).map_err(|_| INVALID)?;
        if blob_digest(&bytes) != id {
            return Err(INVALID);
        }
        let page: Self = serde_json::from_slice(&bytes).map_err(|_| INVALID)?;
        ordered_pack_acks(&page.manifests).map_err(|_| INVALID)?;
        if page.version != 1
            || !page
                .manifests
                .windows(2)
                .all(|pair| pair[0].path < pair[1].path)
            || page.next.as_deref().is_some_and(|id| !valid_digest(id))
        {
            return Err(INVALID);
        }
        Ok(page)
    }
}
