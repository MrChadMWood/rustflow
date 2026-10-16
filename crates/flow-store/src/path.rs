//! Linux candidate: component-wise no-follow directory acquisition and private
//! owned regular files. SQLite's VFS boundary is separately checked/documented.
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
}

fn path_error(error: Errno) -> Error {
    match error {
        Errno::LOOP | Errno::NOTDIR | Errno::ACCESS | Errno::PERM => Error("UNSAFE_WORKSPACE_PATH"),
        Errno::NOSPC => Error("RESOURCE_LIMIT"),
        _ => Error("STORAGE_IO"),
    }
}

impl Root {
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
        Ok(Self { file: directory })
    }

    pub fn filesystem(&self, required_free: usize) -> Result<(), Error> {
        let filesystem = fs::fstatfs(&self.file).map_err(path_error)?;
        let policy: serde_json::Value =
            serde_json::from_str(include_str!("../../../contracts/sqlite-build.json"))
                .map_err(|_| Error("UNVERIFIED_SQLITE_BUILD"))?;
        if filesystem.f_type.to_string() != policy["filesystem_magic"].as_str().unwrap_or("") {
            return Err(Error("UNSUPPORTED_FILESYSTEM"));
        }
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
        Ok(native.join("metadata.sqlite"))
    }

    pub fn open_file(&self, name: &str, write: bool, create: bool) -> Result<Option<File>, Error> {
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
        .map_err(path_error)?;
        self.sync()
    }

    pub fn sync(&self) -> Result<(), Error> {
        self.file.sync_all().map_err(|_| Error("STORAGE_IO"))
    }

    pub fn validate_database_files(&self) -> Result<(), Error> {
        for name in [
            "metadata.sqlite",
            "metadata.sqlite-wal",
            "metadata.sqlite-shm",
        ] {
            self.open_file(name, false, false)?;
        }
        Ok(())
    }
}
