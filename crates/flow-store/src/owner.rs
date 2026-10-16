//! OS-held locks never expire by timestamp and their files are never replaced.
use crate::path::Root;
use flow_model::Error;
use std::fs::{File, TryLockError};

pub(crate) struct Owner {
    _file: File,
}
pub(crate) struct ContentGuard {
    _file: File,
}

impl Owner {
    pub fn acquire(root: &Root, create: bool) -> Result<Self, Error> {
        let file = root
            .open_file("owner.lock", true, create)?
            .ok_or(Error("INCOMPLETE_WORKSPACE"))?;
        match file.try_lock() {
            Ok(()) => Ok(Self { _file: file }),
            Err(TryLockError::WouldBlock) => Err(Error("WORKSPACE_BUSY")),
            Err(_) => Err(Error("STORAGE_IO")),
        }
    }

    pub fn verify(&self, root: &Root) -> Result<(), Error> {
        let current = root
            .open_file("owner.lock", false, false)?
            .ok_or(Error("STALE_OWNER"))?;
        let held = rustix::fs::fstat(&self._file).map_err(|_| Error("STORAGE_IO"))?;
        let named = rustix::fs::fstat(&current).map_err(|_| Error("STORAGE_IO"))?;
        if held.st_nlink != 1 || (held.st_dev, held.st_ino) != (named.st_dev, named.st_ino) {
            return Err(Error("STALE_OWNER"));
        }
        Ok(())
    }
}

impl ContentGuard {
    pub fn shared(root: &Root, create: bool) -> Result<Self, Error> {
        let file = root
            .open_file("retention.lock", create, create)?
            .ok_or(Error("INCOMPLETE_WORKSPACE"))?;
        match file.try_lock_shared() {
            Ok(()) => Ok(Self { _file: file }),
            Err(TryLockError::WouldBlock) => Err(Error("WORKSPACE_BUSY")),
            Err(_) => Err(Error("STORAGE_IO")),
        }
    }
}
