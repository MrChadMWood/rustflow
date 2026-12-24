//! Linux candidate: component-wise no-follow directory acquisition and private
//! owned regular files. SQLite's VFS boundary is separately checked/documented.
use crate::storage_capability;
use flow_model::Error;
use rustix::fs::{self, AtFlags, Mode, OFlags, RenameFlags};
use rustix::io::Errno;
use std::{
    fs::File,
    io::{Read, Write},
    os::fd::AsRawFd,
    path::{Component, Path, PathBuf},
};

pub(crate) struct Root {
    pub file: File,
    // Installed only by the private historical opener after manifest/file proof.
    // Clones retain the same held-root binding; ordinary Root::open has none.
    copied_payloads: Option<std::sync::Arc<CopiedPayloads>>,
}

struct CopiedPayloads {
    entries: std::collections::BTreeMap<String, (String, u64)>,
    owned_memory: usize,
}

fn path_error(error: Errno) -> Error {
    match error {
        Errno::LOOP | Errno::NOTDIR | Errno::ACCESS | Errno::PERM => Error("UNSAFE_WORKSPACE_PATH"),
        Errno::NOSPC => Error("RESOURCE_LIMIT"),
        _ => Error("STORAGE_IO"),
    }
}

/// `renameat2(RENAME_NOREPLACE)` is a required capability, not a transient error.
fn install_error(error: Errno) -> Error {
    if storage_capability::unsupported_operation(error) {
        storage_capability::UNSUPPORTED
    } else {
        path_error(error)
    }
}

impl Root {
    /// Optional private child directory, acquired relative to the held root.
    pub(crate) fn diagnostic_directory(&self, create: bool) -> Result<Option<Self>, Error> {
        self.diagnostic_directory_version(1, create)
    }

    pub(crate) fn diagnostic_directory_version(
        &self,
        version: u8,
        create: bool,
    ) -> Result<Option<Self>, Error> {
        let name = match version {
            1 => "task-logs-v1",
            2 => "task-logs-v2",
            _ => return Err(Error("UNSUPPORTED_TASK_LOG_LAYOUT")),
        };
        if create {
            match fs::mkdirat(&self.file, name, Mode::from_raw_mode(0o700)) {
                Ok(()) => self.sync()?,
                Err(Errno::EXIST) => (),
                Err(e) => return Err(path_error(e)),
            }
        }
        let file: File = match fs::openat(
            &self.file,
            name,
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        ) {
            Ok(fd) => fd.into(),
            Err(Errno::NOENT) if !create => return Ok(None),
            Err(e) => return Err(path_error(e)),
        };
        let info = fs::fstat(&file).map_err(path_error)?;
        if info.st_uid != rustix::process::geteuid().as_raw() || info.st_mode & 0o777 != 0o700 {
            return Err(Error("UNSAFE_WORKSPACE_PATH"));
        }
        Ok(Some(Self {
            file,
            copied_payloads: None,
        }))
    }

    pub fn open(path: &Path, create: bool) -> Result<Self, Error> {
        let path = std::path::absolute(path).map_err(|_| Error("UNSAFE_WORKSPACE_PATH"))?;
        let names: Vec<_> = path
            .components()
            .filter(|part| !matches!(part, Component::RootDir))
            .collect();
        if names.is_empty()
            || names
                .iter()
                .any(|part| !matches!(part, Component::Normal(_)))
        {
            return Err(Error("UNSAFE_WORKSPACE_PATH"));
        }
        let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
        let mut directory: File = fs::open("/", flags, Mode::empty())
            .map_err(path_error)?
            .into();
        for (index, part) in names.iter().enumerate() {
            let Component::Normal(name) = part else {
                return Err(Error("UNSAFE_WORKSPACE_PATH"));
            };
            if create && index == names.len() - 1 {
                match fs::mkdirat(&directory, *name, Mode::from_raw_mode(0o700)) {
                    Ok(()) => fs::fsync(&directory).map_err(path_error)?,
                    Err(Errno::EXIST) => (),
                    Err(error) => return Err(path_error(error)),
                }
            }
            directory = fs::openat(&directory, *name, flags, Mode::empty())
                .map_err(path_error)?
                .into();
        }
        let info = fs::fstat(&directory).map_err(path_error)?;
        if info.st_uid != rustix::process::geteuid().as_raw() || info.st_mode & 0o777 != 0o700 {
            return Err(Error("UNSAFE_WORKSPACE_PATH"));
        }
        Ok(Self {
            file: directory,
            copied_payloads: None,
        })
    }

    pub(crate) fn try_clone(&self) -> Result<Self, Error> {
        Ok(Self {
            file: self.file.try_clone().map_err(|_| Error("STORAGE_IO"))?,
            copied_payloads: self.copied_payloads.clone(),
        })
    }

    /// Private historical-opening context, not a size-only live-reader bypass.
    /// The caller has verified every AVAILABLE manifest payload on this Root.
    pub(crate) fn bind_verified_copy(
        mut self,
        payloads: impl Iterator<Item = (String, String, u64)>,
        owned_memory: usize,
    ) -> Result<Self, Error> {
        self.historical_sqlite_path()?;
        self.copied_payloads = Some(std::sync::Arc::new(CopiedPayloads {
            entries: payloads
                .map(|(name, digest, bytes)| (name, (digest, bytes)))
                .collect(),
            owned_memory,
        }));
        Ok(self)
    }

    pub(crate) fn copied_payload(
        &self,
        name: &str,
        digest: &str,
        bytes: u64,
    ) -> Result<bool, Error> {
        let Some(payloads) = &self.copied_payloads else {
            return Ok(false);
        };
        self.historical_sqlite_path()?;
        if payloads
            .entries
            .get(name)
            .is_none_or(|entry| entry.0 != digest || entry.1 != bytes)
        {
            return Err(Error("BACKUP_INVENTORY_MISMATCH"));
        }
        Ok(true)
    }

    pub(crate) fn copied_memory(&self) -> usize {
        self.copied_payloads
            .as_ref()
            .map_or(0, |value| value.owned_memory)
    }

    pub(crate) fn read_sqlite_path(&self) -> Result<PathBuf, Error> {
        if self.copied_payloads.is_some() {
            self.historical_sqlite_path()
        } else {
            self.sqlite_path()
        }
    }

    pub fn filesystem(&self, required_free: usize) -> Result<(), Error> {
        // Capability admission: no filesystem identity pin, only a refusal of
        // known-unsafe kinds. Missing operations refuse at their own syscall.
        storage_capability::admit_type(
            storage_capability::filesystem_type(&self.file).map_err(path_error)?,
            storage_capability::UNSUPPORTED,
        )?;
        let space = fs::fstatvfs(&self.file).map_err(path_error)?;
        let available = u128::from(space.f_bavail) * u128::from(space.f_frsize);
        if available < required_free as u128 {
            return Err(Error("RESOURCE_LIMIT"));
        }
        Ok(())
    }

    pub fn path(&self, name: &str) -> PathBuf {
        PathBuf::from(format!("/proc/self/fd/{}/{}", self.file.as_raw_fd(), name))
    }

    pub fn sqlite_path(&self) -> Result<PathBuf, Error> {
        self.reject_historical_layout()?;
        self.sqlite_named_path("metadata.sqlite")
    }

    /// A historical container has no ordinary native database/header pair.
    pub fn reject_historical_layout(&self) -> Result<(), Error> {
        if self.database_file_size("historical.sqlite")?.is_some() {
            return Err(Error("INACTIVE_WORKSPACE"));
        }
        Ok(())
    }

    pub fn historical_sqlite_path(&self) -> Result<PathBuf, Error> {
        if self.database_file_size("historical.sqlite")?.is_none() {
            return Err(Error("INCOMPLETE_BACKUP"));
        }
        for name in [
            "metadata.sqlite",
            "metadata.sqlite-wal",
            "metadata.sqlite-shm",
            "historical.sqlite-wal",
            "historical.sqlite-shm",
            "historical.sqlite-journal",
        ] {
            if self.database_file_size(name)?.is_some() {
                return Err(Error("INVALID_BACKUP"));
            }
        }
        self.sqlite_named_path("historical.sqlite")
    }

    fn sqlite_named_path(&self, name: &str) -> Result<PathBuf, Error> {
        // SQLite NOFOLLOW rejects even the trusted /proc descriptor link. Resolve
        // that kernel-owned link, then re-open every directory component without
        // following links and verify the held directory identity. NOFOLLOW stays
        // enabled at the SQLite VFS boundary; full concurrent VFS path-race
        // qualification remains an explicit later security obligation.
        let native = std::fs::read_link(format!("/proc/self/fd/{}", self.file.as_raw_fd()))
            .map_err(|_| Error("UNSAFE_WORKSPACE_PATH"))?;
        let reopened = Self::open(&native, false)?;
        let expected = fs::fstat(&self.file).map_err(path_error)?;
        let actual = fs::fstat(&reopened.file).map_err(path_error)?;
        if (actual.st_dev, actual.st_ino) != (expected.st_dev, expected.st_ino) {
            return Err(Error("UNSAFE_WORKSPACE_PATH"));
        }
        Ok(native.join(name))
    }

    pub fn open_file(&self, name: &str, write: bool, create: bool) -> Result<Option<File>, Error> {
        // Closing even an unrelated descriptor for a database/SHM inode drops
        // this process's POSIX locks, including SQLite's SHM deadman lock.
        // Those files must be opened and closed only by SQLite's VFS.
        if matches!(
            name,
            "metadata.sqlite"
                | "metadata.sqlite-wal"
                | "metadata.sqlite-shm"
                | "historical.sqlite"
                | "historical.sqlite-wal"
                | "historical.sqlite-shm"
                | "historical.sqlite-journal"
        ) {
            return Err(Error("SQLITE_FILE_ACCESS_REQUIRES_VFS"));
        }
        let mut flags = OFlags::NOFOLLOW | OFlags::CLOEXEC | OFlags::NONBLOCK;
        flags |= if write { OFlags::RDWR } else { OFlags::RDONLY };
        if create {
            flags |= OFlags::CREATE;
        }
        let file: File = match fs::openat(&self.file, name, flags, Mode::from_raw_mode(0o600)) {
            Ok(fd) => fd.into(),
            Err(Errno::NOENT) if !create => return Ok(None),
            Err(error) => return Err(path_error(error)),
        };
        let info = fs::fstat(&file).map_err(path_error)?;
        if !file.metadata().map_err(|_| Error("STORAGE_IO"))?.is_file()
            || info.st_nlink != 1
            || info.st_uid != rustix::process::geteuid().as_raw()
            || info.st_mode & 0o777 != 0o600
        {
            return Err(Error("UNSAFE_WORKSPACE_PATH"));
        }
        Ok(Some(file))
    }

    pub fn read(&self, name: &str, maximum: usize) -> Result<Option<Vec<u8>>, Error> {
        let Some(file) = self.open_file(name, false, false)? else {
            return Ok(None);
        };
        let mut bytes = Vec::new();
        file.take(
            u64::try_from(maximum)
                .ok()
                .and_then(|n| n.checked_add(1))
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )
        .read_to_end(&mut bytes)
        .map_err(|_| Error("STORAGE_IO"))?;
        if bytes.len() > maximum {
            return Err(Error("RESOURCE_LIMIT"));
        }
        Ok(Some(bytes))
    }

    pub fn install(&self, name: &str, bytes: &[u8]) -> Result<(), Error> {
        let pending = format!("{name}.pending");
        // This is reserved initialization staging, used only under the owner lock
        // after validating the persisted bootstrap intent or an empty directory.
        if let Some(file) = self.open_file(&pending, true, false)? {
            drop(file);
            fs::unlinkat(&self.file, pending.as_str(), AtFlags::empty()).map_err(path_error)?;
        }
        let mut file: File = fs::openat(
            &self.file,
            pending.as_str(),
            OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::from_raw_mode(0o600),
        )
        .map_err(path_error)?
        .into();
        file.write_all(bytes).map_err(|_| Error("STORAGE_IO"))?;
        file.sync_all().map_err(|_| Error("STORAGE_IO"))?;
        fs::renameat_with(
            &self.file,
            pending.as_str(),
            &self.file,
            name,
            RenameFlags::NOREPLACE,
        )
        .map_err(install_error)?;
        self.sync()
    }

    pub fn sync(&self) -> Result<(), Error> {
        self.file.sync_all().map_err(|_| Error("STORAGE_IO"))
    }

    /// One bounded reserved source staging slot. Never truncate an existing
    /// object or discard an incomplete/different staged payload.
    pub fn install_source(&self, name: &str, bytes: &[u8]) -> Result<(), Error> {
        self.install_capture(name, "source.capture.pending", bytes)
    }

    /// Same private immutable install protocol, with an operation-owned slot.
    pub fn install_capture(&self, name: &str, pending: &str, bytes: &[u8]) -> Result<(), Error> {
        if let Some(existing) = self.read(name, bytes.len())? {
            if existing != bytes {
                return Err(Error("CORRUPT_SOURCE_BYTES"));
            }
            self.open_file(name, false, false)?
                .ok_or(Error("STORAGE_IO"))?
                .sync_all()
                .map_err(|_| Error("STORAGE_IO"))?;
            self.sync()?;
            // Cache reuse must not touch an unrelated interrupted capture.
            return Ok(());
        }
        if let Some(staged) = self.read(pending, bytes.len())? {
            if staged != bytes {
                return Err(Error("INCOMPLETE_SOURCE_CAPTURE"));
            }
            self.open_file(pending, false, false)?
                .ok_or(Error("STORAGE_IO"))?
                .sync_all()
                .map_err(|_| Error("STORAGE_IO"))?;
        } else {
            let mut file: File = fs::openat(
                &self.file,
                pending,
                OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                Mode::from_raw_mode(0o600),
            )
            .map_err(path_error)?
            .into();
            file.write_all(bytes).map_err(|_| Error("STORAGE_IO"))?;
            file.sync_all().map_err(|_| Error("STORAGE_IO"))?;
        }
        fs::renameat_with(
            &self.file,
            pending,
            &self.file,
            name,
            RenameFlags::NOREPLACE,
        )
        .map_err(install_error)?;
        self.sync()
    }

    pub fn validate_database_files(&self) -> Result<(), Error> {
        for name in [
            "metadata.sqlite",
            "metadata.sqlite-wal",
            "metadata.sqlite-shm",
        ] {
            self.database_file_size(name)?;
        }
        Ok(())
    }

    /// No descriptor acquisition: fstatat cannot release SQLite's POSIX locks.
    /// This preserves no-follow/type/link/owner/mode checks, not a claim of a
    /// qualified concurrent path-replacement-resistant SQLite VFS.
    pub fn database_file_size(&self, name: &str) -> Result<Option<u64>, Error> {
        if !matches!(
            name,
            "metadata.sqlite"
                | "metadata.sqlite-wal"
                | "metadata.sqlite-shm"
                | "historical.sqlite"
                | "historical.sqlite-wal"
                | "historical.sqlite-shm"
                | "historical.sqlite-journal"
        ) {
            return Err(Error("UNSAFE_WORKSPACE_PATH"));
        }
        let info = match fs::statat(&self.file, name, AtFlags::SYMLINK_NOFOLLOW) {
            Ok(info) => info,
            Err(Errno::NOENT) => return Ok(None),
            Err(error) => return Err(path_error(error)),
        };
        if fs::FileType::from_raw_mode(info.st_mode) != fs::FileType::RegularFile
            || info.st_nlink != 1
            || info.st_uid != rustix::process::geteuid().as_raw()
            || info.st_mode & 0o777 != 0o600
        {
            return Err(Error("UNSAFE_WORKSPACE_PATH"));
        }
        Ok(Some(
            u64::try_from(info.st_size).map_err(|_| Error("STORAGE_IO"))?,
        ))
    }

    /// Sync a newly created database before SQLite opens it. Existing inodes
    /// are inspected only: another connection in this process may hold locks.
    pub fn prepare_database_file(&self) -> Result<(), Error> {
        match fs::openat(
            &self.file,
            "metadata.sqlite",
            OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::from_raw_mode(0o600),
        ) {
            Ok(fd) => {
                let file: File = fd.into();
                file.sync_all().map_err(|_| Error("STORAGE_IO"))?;
            }
            Err(Errno::EXIST) => {
                self.database_file_size("metadata.sqlite")?
                    .ok_or(Error("STORAGE_IO"))?;
            }
            Err(error) => return Err(path_error(error)),
        }
        self.sync()
    }
}

#[cfg(test)]
#[path = "path_tests.rs"]
mod tests;
