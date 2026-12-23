//! OS-held locks never expire by timestamp and their files are never replaced.
//! Each guard releases its own lock explicitly when dropped, so a child that a
//! concurrent thread spawned cannot keep it held until that child's `exec`.
use crate::advisory_lock::Locked;
use crate::path::Root;
use flow_model::Error;
use std::fs::{File, TryLockError};

pub(crate) struct Owner {
    _file: Locked<File>,
}
pub(crate) struct ContentGuard {
    _file: Locked<File>,
}

impl Owner {
    pub fn acquire(root: &Root, create: bool) -> Result<Self, Error> {
        root.reject_historical_layout()?;
        if let Some(mut format) = root.open_file("format.json", false, false)? {
            use std::io::Read;
            let mut magic = [0u8; 5];
            if format.read_exact(&mut magic).is_ok()
                && matches!(&magic, b"lf/r1" | b"lf/b1" | b"lf/r2" | b"lf/b2")
            {
                return Err(Error("INACTIVE_WORKSPACE"));
            }
        }
        let file = root
            .open_file("owner.lock", true, create)?
            .ok_or(Error("INCOMPLETE_WORKSPACE"))?;
        match Locked::exclusive(file) {
            Ok(file) => Ok(Self { _file: file }),
            Err(TryLockError::WouldBlock) => Err(Error("WORKSPACE_BUSY")),
            Err(_) => Err(Error("STORAGE_IO")),
        }
    }

    pub fn verify(&self, root: &Root) -> Result<(), Error> {
        let current = root
            .open_file("owner.lock", false, false)?
            .ok_or(Error("STALE_OWNER"))?;
        let held = rustix::fs::fstat(&*self._file).map_err(|_| Error("STORAGE_IO"))?;
        let named = rustix::fs::fstat(&current).map_err(|_| Error("STORAGE_IO"))?;
        if held.st_nlink != 1 || (held.st_dev, held.st_ino) != (named.st_dev, named.st_ino) {
            return Err(Error("STALE_OWNER"));
        }
        Ok(())
    }
}

impl ContentGuard {
    pub fn verify(&self, root: &Root) -> Result<(), Error> {
        let named = root
            .open_file("retention.lock", false, false)?
            .ok_or(Error("CONTENT_GUARD_LOST"))?;
        let held = rustix::fs::fstat(&*self._file).map_err(|_| Error("STORAGE_IO"))?;
        let current = rustix::fs::fstat(&named).map_err(|_| Error("STORAGE_IO"))?;
        if held.st_nlink != 1 || (held.st_dev, held.st_ino) != (current.st_dev, current.st_ino) {
            return Err(Error("CONTENT_GUARD_LOST"));
        }
        Ok(())
    }

    pub fn exclusive(root: &Root) -> Result<Self, Error> {
        let file = root
            .open_file("retention.lock", true, false)?
            .ok_or(Error("INCOMPLETE_WORKSPACE"))?;
        match Locked::exclusive(file) {
            Ok(file) => Ok(Self { _file: file }),
            Err(TryLockError::WouldBlock) => Err(Error("GC_BUSY")),
            Err(_) => Err(Error("STORAGE_IO")),
        }
    }

    pub fn shared(root: &Root, create: bool) -> Result<Self, Error> {
        let file = root
            .open_file("retention.lock", create, create)?
            .ok_or(Error("INCOMPLETE_WORKSPACE"))?;
        match Locked::shared(file) {
            Ok(file) => Ok(Self { _file: file }),
            Err(TryLockError::WouldBlock) => Err(Error("WORKSPACE_BUSY")),
            Err(_) => Err(Error("STORAGE_IO")),
        }
    }
}

#[cfg(test)]
#[path = "owner_tests.rs"]
mod tests;
