//! Bounded descriptor-relative no-follow reads of a selected local snapshot.
//! This is not authenticity or hostile concurrently-mutating filesystem qualification.
use flow_model::{Error, Limits, json};
use serde_json::Value;
use std::{
    fs::File,
    io::{Read, Write},
    path::Path,
};
pub const JSON_CAP: usize = 1024 * 1024;
pub const RAW_CAP: usize = 8 * 1024 * 1024;
pub const TOTAL_CAP: usize = 32 * 1024 * 1024;
pub fn parse(bytes: &[u8]) -> Result<Value, Error> {
    json::parse(
        bytes,
        Limits {
            bytes: JSON_CAP,
            depth: 32,
            nodes: 131072,
            integer_digits: 20,
        },
    )
}
fn read_file(mut file: File, maximum: usize) -> Result<Vec<u8>, Error> {
    let meta = file.metadata().map_err(|_| Error("EVIDENCE_IO"))?;
    if !meta.is_file() {
        return Err(Error("UNSAFE_EVIDENCE_PATH"));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if meta.nlink() != 1 {
            return Err(Error("UNSAFE_EVIDENCE_PATH"));
        }
    }
    if meta.len() > maximum as u64 {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let mut bytes = Vec::new();
    (&mut file)
        .take(maximum.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))? as u64)
        .read_to_end(&mut bytes)
        .map_err(|_| Error("EVIDENCE_IO"))?;
    if bytes.len() > maximum {
        return Err(Error("RESOURCE_LIMIT"));
    }
    Ok(bytes)
}
#[cfg(unix)]
fn open_relative(
    directory: &File,
    names: &[&std::ffi::OsStr],
    want_dir: bool,
) -> Result<File, Error> {
    open_relative_optional(directory, names, want_dir)?.ok_or(Error("UNSAFE_EVIDENCE_PATH"))
}
#[cfg(unix)]
fn open_relative_optional(
    directory: &File,
    names: &[&std::ffi::OsStr],
    want_dir: bool,
) -> Result<Option<File>, Error> {
    use rustix::fs::{Mode, OFlags, openat};
    let mut parent = directory.try_clone().map_err(|_| Error("EVIDENCE_IO"))?;
    for (index, name) in names.iter().enumerate() {
        let dir = want_dir || index + 1 < names.len();
        let flags = OFlags::RDONLY
            | OFlags::CLOEXEC
            | OFlags::NOFOLLOW
            | OFlags::NONBLOCK
            | if dir {
                OFlags::DIRECTORY
            } else {
                OFlags::empty()
            };
        parent = match openat(&parent, *name, flags, Mode::empty()) {
            Ok(fd) => fd.into(),
            Err(rustix::io::Errno::NOENT) => return Ok(None),
            Err(_) => return Err(Error("UNSAFE_EVIDENCE_PATH")),
        };
    }
    Ok(Some(parent))
}
#[cfg(unix)]
fn open_direct(path: &Path, want_dir: bool) -> Result<File, Error> {
    use std::path::Component;
    let absolute = std::path::absolute(path).map_err(|_| Error("UNSAFE_EVIDENCE_PATH"))?;
    let mut names = Vec::new();
    for part in absolute.components() {
        match part {
            Component::RootDir => (),
            Component::Normal(name) => names.push(name),
            _ => return Err(Error("UNSAFE_EVIDENCE_PATH")),
        }
    }
    let root: File = rustix::fs::open(
        "/",
        rustix::fs::OFlags::RDONLY | rustix::fs::OFlags::DIRECTORY | rustix::fs::OFlags::CLOEXEC,
        rustix::fs::Mode::empty(),
    )
    .map_err(|_| Error("EVIDENCE_IO"))?
    .into();
    if names.is_empty() && !want_dir {
        return Err(Error("UNSAFE_EVIDENCE_PATH"));
    }
    open_relative(&root, &names, want_dir)
}
#[cfg(not(unix))]
fn open_direct(_path: &Path, _want_dir: bool) -> Result<File, Error> {
    Err(Error("UNSUPPORTED_SECURE_INSPECTION"))
}
pub fn read_json(path: &Path) -> Result<Value, Error> {
    parse(&read_file(open_direct(path, false)?, JSON_CAP)?)
}

pub fn read_bytes(path: &Path, maximum: usize) -> Result<Vec<u8>, Error> {
    read_file(open_direct(path, false)?, maximum)
}
pub struct EvidenceRoot {
    directory: File,
}
fn relative_path(path: &str) -> Result<(), Error> {
    if path.is_empty()
        || path.contains(['\\', ':', '\0'])
        || path.starts_with('/')
        || path.split('/').any(|part| matches!(part, "" | "." | ".."))
    {
        return Err(Error("UNSAFE_EVIDENCE_PATH"));
    }
    Ok(())
}
pub fn read_budgeted_json(
    root: &EvidenceRoot,
    path: &Value,
    remaining: &mut usize,
) -> Result<Value, Error> {
    let bytes = root.read(
        path.as_str().ok_or(Error("INVALID_EVIDENCE"))?,
        JSON_CAP.min(*remaining),
    )?;
    *remaining = remaining
        .checked_sub(bytes.len())
        .ok_or(Error("RESOURCE_LIMIT"))?;
    parse(&bytes)
}
impl EvidenceRoot {
    pub fn open(path: &Path) -> Result<Self, Error> {
        Ok(Self {
            directory: open_direct(path, true)?,
        })
    }
    pub fn read(&self, path: &str, maximum: usize) -> Result<Vec<u8>, Error> {
        relative_path(path)?;
        #[cfg(unix)]
        {
            let names: Vec<_> = path.split('/').map(std::ffi::OsStr::new).collect();
            read_file(open_relative(&self.directory, &names, false)?, maximum)
        }
        #[cfg(not(unix))]
        {
            let _ = maximum;
            Err(Error("UNSUPPORTED_SECURE_INSPECTION"))
        }
    }
    /// Optional retained fixture content: only genuine ENOENT is absence.
    /// Unsafe paths, links, permissions/type errors are never cache misses.
    pub fn read_optional(&self, path: &str, maximum: usize) -> Result<Option<Vec<u8>>, Error> {
        relative_path(path)?;
        #[cfg(unix)]
        {
            let names: Vec<_> = path.split('/').map(std::ffi::OsStr::new).collect();
            open_relative_optional(&self.directory, &names, false)?
                .map(|file| read_file(file, maximum))
                .transpose()
        }
        #[cfg(not(unix))]
        {
            let _ = maximum;
            Err(Error("UNSUPPORTED_SECURE_INSPECTION"))
        }
    }

    /// Only explicit writer/quarantine commands call this. Content-addressed
    /// files never overwrite existing bytes; publication follows file+dir sync.
    #[cfg(unix)]
    pub fn install(&self, name: &str, bytes: &[u8]) -> Result<(), Error> {
        use rustix::fs::{self, Mode, OFlags, RenameFlags};
        use std::sync::atomic::{AtomicU64, Ordering};
        static NEXT: AtomicU64 = AtomicU64::new(0);
        if name.is_empty() || name.contains(['/', '\\', ':', '\0']) || matches!(name, "." | "..") {
            return Err(Error("UNSAFE_EVIDENCE_PATH"));
        }
        let flags = OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC;
        match fs::openat(&self.directory, name, flags, Mode::empty()) {
            Ok(fd) => {
                let file: File = fd.into();
                let existing = read_file(
                    file.try_clone().map_err(|_| Error("EVIDENCE_IO"))?,
                    bytes.len(),
                )?;
                if existing != bytes {
                    return Err(Error("EVIDENCE_OBJECT_COLLISION"));
                }
                file.sync_all()
                    .and_then(|()| self.directory.sync_all())
                    .map_err(|_| Error("EVIDENCE_IO"))?;
                return Ok(());
            }
            Err(rustix::io::Errno::NOENT) => (),
            Err(_) => return Err(Error("UNSAFE_EVIDENCE_PATH")),
        }
        let sequence = NEXT
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
            .map_err(|_| Error("RESOURCE_LIMIT"))?;
        let pending = format!(".evidence-{}-{sequence}.pending", std::process::id());
        let mut file: File = fs::openat(
            &self.directory,
            pending.as_str(),
            OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::from_raw_mode(0o600),
        )
        .map_err(|_| Error("EVIDENCE_IO"))?
        .into();
        file.write_all(bytes)
            .and_then(|()| file.sync_all())
            .map_err(|_| Error("EVIDENCE_IO"))?;
        match fs::renameat_with(
            &self.directory,
            pending.as_str(),
            &self.directory,
            name,
            RenameFlags::NOREPLACE,
        ) {
            Ok(()) => self.directory.sync_all().map_err(|_| Error("EVIDENCE_IO")),
            Err(rustix::io::Errno::EXIST) => {
                let existing = self.read(name, bytes.len())?;
                if existing != bytes {
                    return Err(Error("EVIDENCE_OBJECT_COLLISION"));
                }
                fs::unlinkat(&self.directory, pending.as_str(), fs::AtFlags::empty())
                    .map_err(|_| Error("EVIDENCE_IO"))?;
                self.directory.sync_all().map_err(|_| Error("EVIDENCE_IO"))
            }
            Err(_) => Err(Error("EVIDENCE_IO")),
        }
    }
    #[cfg(not(unix))]
    pub fn install(&self, _name: &str, _bytes: &[u8]) -> Result<(), Error> {
        Err(Error("UNSUPPORTED_SECURE_INSPECTION"))
    }

    #[cfg(unix)]
    pub fn quarantine_dir(&self) -> Result<Self, Error> {
        match rustix::fs::mkdirat(
            &self.directory,
            "quarantine",
            rustix::fs::Mode::from_raw_mode(0o700),
        ) {
            Ok(()) => self
                .directory
                .sync_all()
                .map_err(|_| Error("EVIDENCE_IO"))?,
            Err(rustix::io::Errno::EXIST) => (),
            Err(_) => return Err(Error("EVIDENCE_IO")),
        }
        Ok(Self {
            directory: open_relative(&self.directory, &[std::ffi::OsStr::new("quarantine")], true)?,
        })
    }
    #[cfg(not(unix))]
    pub fn quarantine_dir(&self) -> Result<Self, Error> {
        Err(Error("UNSUPPORTED_SECURE_INSPECTION"))
    }
}
