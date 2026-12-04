//! Owner-private provisioning shared by the native operator entry points.
use flow_model::Error;
use flow_runtime::operator_recovery::unix_inbox::trusted_parents;
use std::{
    fs::{self, Metadata, OpenOptions},
    io::Read,
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::Path,
};

const CONFIG: Error = Error("INVALID_RECOVERY_CONFIG");

pub(crate) fn read_private_config<T: serde::de::DeserializeOwned>(
    path: &Path,
    uid: u32,
    limit: u64,
) -> Result<T, Error> {
    let raw = read_private_file(path, uid, limit)?;
    if raw.iter().find(|b| !b.is_ascii_whitespace()) != Some(&b'{') {
        return Err(CONFIG);
    }
    serde_json::from_slice(&raw).map_err(|_| CONFIG)
}

pub(crate) fn read_private_file(path: &Path, uid: u32, limit: u64) -> Result<Vec<u8>, Error> {
    trusted_parents(path, uid).map_err(|_| CONFIG)?;
    private_metadata(&fs::symlink_metadata(path).map_err(|_| CONFIG)?, uid)?;
    let flags = (rustix::fs::OFlags::NOFOLLOW | rustix::fs::OFlags::NONBLOCK).bits();
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(flags as i32)
        .open(path)
        .map_err(|_| CONFIG)?;
    private_metadata(&file.metadata().map_err(|_| CONFIG)?, uid)?;
    let mut raw = Vec::new();
    file.take(limit + 1)
        .read_to_end(&mut raw)
        .map_err(|_| CONFIG)?;
    if raw.len() as u64 > limit {
        return Err(CONFIG);
    }
    Ok(raw)
}

pub(crate) fn validate_private_database(path: &Path, uid: u32) -> Result<(), Error> {
    trusted_parents(path, uid).map_err(|_| CONFIG)?;
    // SQLite opens sidecars by name; its immediate parent cannot be shared.
    let parent = fs::symlink_metadata(path.parent().ok_or(CONFIG)?).map_err(|_| CONFIG)?;
    if parent.uid() != uid || parent.mode() & 0o022 != 0 {
        return Err(CONFIG);
    }
    private_metadata(&fs::symlink_metadata(path).map_err(|_| CONFIG)?, uid)
}

fn private_metadata(meta: &Metadata, uid: u32) -> Result<(), Error> {
    if !meta.is_file() || meta.uid() != uid || meta.mode() & 0o077 != 0 {
        return Err(CONFIG);
    }
    Ok(())
}
