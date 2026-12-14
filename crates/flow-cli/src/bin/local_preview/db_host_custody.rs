//! Owner-local epoch record and durable spend operations.

use rustix::{
    fd::{AsFd, OwnedFd},
    fs::{self, FlockOperation, Mode, OFlags},
    io::Errno,
    process::geteuid,
};
use serde_json::Value;
use std::{
    fs::File,
    io::{Read, Write},
    os::unix::fs::MetadataExt,
};

pub(super) const MAX_RECORD: usize = 4096;
pub(super) const OPEN_READ: OFlags = OFlags::RDONLY
    .union(OFlags::CLOEXEC)
    .union(OFlags::NOFOLLOW)
    .union(OFlags::NONBLOCK);

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Stop {
    Refused,
    Busy,
    Spent,
    Expired,
    Unconfirmed,
    LocalIo,
}
pub(super) type Result<T> = std::result::Result<T, Stop>;

pub(super) fn directory(fd: rustix::io::Result<OwnedFd>) -> Result<File> {
    let dir = File::from(fd.map_err(|_| Stop::Refused)?);
    let info = dir.metadata().map_err(|_| Stop::LocalIo)?;
    if !info.is_dir() || info.uid() != geteuid().as_raw() || info.mode() & 0o7777 != 0o700 {
        return Err(Stop::Refused);
    }
    Ok(dir)
}

pub(super) fn lock(dir: impl AsFd) -> Result<()> {
    fs::flock(dir, FlockOperation::NonBlockingLockExclusive).map_err(|error| {
        if error == Errno::WOULDBLOCK {
            Stop::Busy
        } else {
            Stop::LocalIo
        }
    })
}

pub(super) fn encode(value: &Value) -> Result<Vec<u8>> {
    let mut value = value.clone();
    value.sort_all_objects();
    let bytes = serde_json::to_vec(&value).map_err(|_| Stop::Refused)?;
    if bytes.len() > MAX_RECORD || !bytes.is_ascii() {
        return Err(Stop::Refused);
    }
    Ok(bytes)
}

pub(super) fn read_private(dir: &File, name: &str, limit: usize, durable: bool) -> Result<Vec<u8>> {
    let file =
        File::from(fs::openat(dir, name, OPEN_READ, Mode::empty()).map_err(|_| Stop::Refused)?);
    let meta = file.metadata().map_err(|_| Stop::LocalIo)?;
    if !meta.is_file()
        || meta.nlink() != 1
        || meta.uid() != geteuid().as_raw()
        || meta.mode() & 0o7777 != 0o400
        || !(1..=limit as u64).contains(&meta.len())
    {
        return Err(Stop::Refused);
    }
    let mut bytes = Vec::new();
    (&file)
        .take(limit as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| Stop::LocalIo)?;
    if bytes.len() as u64 != meta.len() {
        return Err(Stop::Refused);
    }
    if durable {
        file.sync_all()
            .and_then(|()| dir.sync_all())
            .map_err(|_| Stop::LocalIo)?;
    }
    Ok(bytes)
}

pub(super) fn exact(dir: &File, name: &str, expected: &[u8], durable: bool) -> Result<()> {
    if read_private(dir, name, MAX_RECORD, durable)? != expected {
        return Err(Stop::Refused);
    }
    Ok(())
}

pub(super) fn write_once(dir: &File, name: &str, bytes: &[u8]) -> Result<()> {
    let mut file = File::from(
        fs::openat(
            dir,
            name,
            OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::RUSR,
        )
        .map_err(|error| {
            if error == Errno::EXIST {
                Stop::Spent
            } else {
                Stop::LocalIo
            }
        })?,
    );
    // Never remove an interrupted spend, even if native startup never ran.
    if file.write(bytes).map_err(|_| Stop::LocalIo)? != bytes.len() {
        return Err(Stop::LocalIo);
    }
    file.sync_all().map_err(|_| Stop::LocalIo)?;
    drop(file);
    dir.sync_all().map_err(|_| Stop::LocalIo)
}
