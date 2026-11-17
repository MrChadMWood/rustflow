//! Descriptor-contained, read-only local byte capture. Not a FILES_COMPAT seal.
use flow_model::{Error, identity, profile::OperationalProfile};
use rustix::fs::{Mode, OFlags, open, openat};
use std::{
    fs::{File, Metadata},
    io::Read,
    os::unix::ffi::OsStrExt,
    os::unix::fs::MetadataExt,
    path::{Component, Path},
};

const READ: OFlags = OFlags::RDONLY
    .union(OFlags::CLOEXEC)
    .union(OFlags::NOFOLLOW)
    .union(OFlags::NONBLOCK);

/// One allowance shared by all captures in a finite invocation. Failed work is
/// charged too. Retained bytes are not refunded on drop or renewed per object.
pub struct CaptureBudget {
    work: usize,
    retained: usize,
    object_bytes: usize,
    handles: usize,
}

impl CaptureBudget {
    pub fn from_profile(profile: &OperationalProfile) -> Result<Self, Error> {
        Ok(Self {
            work: profile.limit("observation_invocation_work")?,
            retained: profile
                .limit("observation_staging_bytes")?
                .min(profile.limit("parser_memory_bytes")? / 8),
            object_bytes: profile.limit("observation_object_bytes")?,
            // Keep two transient descriptors available for ancestor traversal
            // and entry rechecks, in addition to all retained scopes/captures.
            handles: profile
                .limit("live_descriptors")?
                .checked_sub(2)
                .ok_or(Error("UNSUPPORTED_PROFILE"))?,
        })
    }

    fn charge(&mut self, work: usize) -> Result<(), Error> {
        // Exhaustion is sticky, including when a caller retries after failure.
        let remaining = self.work.checked_sub(work);
        self.work = remaining.unwrap_or(0);
        remaining.map(|_| ()).ok_or(Error("RESOURCE_LIMIT"))
    }

    fn reserve(&mut self, bytes: usize) -> Result<(), Error> {
        if bytes > self.object_bytes || bytes > self.retained {
            return Err(Error("RESOURCE_LIMIT"));
        }
        // Byte read, SHA-256 input, final equality/copy allowance. No parser or
        // store-proof allowance is claimed by this lower-level capture boundary.
        self.charge(bytes.checked_mul(4).ok_or(Error("RESOURCE_LIMIT"))?)?;
        self.retained -= bytes;
        Ok(())
    }

    fn retain_handle(&mut self) -> Result<(), Error> {
        self.handles = self.handles.checked_sub(1).ok_or(Error("RESOURCE_LIMIT"))?;
        Ok(())
    }
}

/// A grant to one explicitly selected directory, held by descriptor. Ancestors
/// are traversed without following links; child paths never escape this handle.
/// This is containment, not isolation from malicious code running as this UID.
pub struct ReadScope {
    root: File,
}

impl ReadScope {
    pub fn open(path: &Path, budget: &mut CaptureBudget) -> Result<Self, Error> {
        if !path.is_absolute() || path.as_os_str().len() > 4096 {
            return Err(Error("INVALID_OBSERVATION_SCOPE"));
        }
        if path
            .as_os_str()
            .as_bytes()
            .split(|b| *b == b'/')
            .any(|part| part == b"." || part == b"..")
        {
            return Err(Error("INVALID_OBSERVATION_SCOPE"));
        }
        budget.charge(256 + path.as_os_str().len())?;
        budget.retain_handle()?;
        let directory = OFlags::PATH | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
        let mut root = File::from(
            open("/", directory, Mode::empty())
                .map_err(|_| Error("OBSERVATION_SOURCE_UNAVAILABLE"))?,
        );
        for part in path.components() {
            match part {
                Component::RootDir => {}
                Component::Normal(name) => {
                    budget.charge(256)?;
                    root = File::from(
                        openat(&root, name, directory, Mode::empty())
                            .map_err(|_| Error("OBSERVATION_SOURCE_UNAVAILABLE"))?,
                    );
                }
                _ => return Err(Error("INVALID_OBSERVATION_SCOPE")),
            }
        }
        Ok(Self { root })
    }

    fn open_child(&self, name: &str, budget: &mut CaptureBudget) -> Result<File, Error> {
        // This first boundary intentionally grants only direct files. Directory
        // recursion requires a separately specified discovery/cursor contract.
        if name.is_empty()
            || name.len() > 255
            || name == "."
            || name == ".."
            || name.contains(['/', '\\', '\0'])
        {
            return Err(Error("INVALID_OBSERVATION_LOCATOR"));
        }
        budget.charge(256)?;
        let file = File::from(
            openat(&self.root, name, READ, Mode::empty())
                .map_err(|_| Error("OBSERVATION_SOURCE_UNAVAILABLE"))?,
        );
        version(&file)?;
        Ok(file)
    }

    /// Capture only an exact expected raw byte count/digest supplied by the
    /// caller's publication contract. A matching digest is integrity, not proof
    /// that a producer completed or sealed a semantic observation.
    pub fn capture(
        &self,
        name: &str,
        expected_bytes: u64,
        expected_digest: &str,
        budget: &mut CaptureBudget,
    ) -> Result<CapturedFile, Error> {
        validate_digest(expected_digest)?;
        budget.retain_handle()?;
        let mut file = self.open_child(name, budget)?;
        let before = version(&file)?;
        if before.size != expected_bytes {
            return Err(Error("OBSERVATION_SOURCE_CHANGED"));
        }
        let count = usize::try_from(expected_bytes).map_err(|_| Error("RESOURCE_LIMIT"))?;
        budget.reserve(count)?;
        let mut bytes = Vec::new();
        bytes
            .try_reserve_exact(count)
            .map_err(|_| Error("RESOURCE_LIMIT"))?;
        bytes.resize(count, 0);
        file.read_exact(&mut bytes)
            .map_err(|_| Error("OBSERVATION_SOURCE_CHANGED"))?;
        let mut suffix = [0u8; 1];
        if file
            .read(&mut suffix)
            .map_err(|_| Error("OBSERVATION_SOURCE_UNAVAILABLE"))?
            != 0
        {
            return Err(Error("OBSERVATION_SOURCE_CHANGED"));
        }
        if identity::blob_digest(&bytes) != expected_digest {
            return Err(Error("OBSERVATION_SOURCE_CORRUPT"));
        }
        let root = self
            .root
            .metadata()
            .map_err(|_| Error("OBSERVATION_SOURCE_UNAVAILABLE"))?;
        let capture = CapturedFile {
            file,
            before,
            root: (root.dev(), root.ino()),
            name: name.to_owned(),
            bytes,
        };
        capture.recheck(self, budget)?;
        Ok(capture)
    }
}

#[derive(Debug, PartialEq, Eq)]
struct FileVersion {
    device: u64,
    inode: u64,
    size: u64,
    modified: (i64, i64),
    changed: (i64, i64),
    mode: u32,
    uid: u32,
    gid: u32,
}

fn version(file: &File) -> Result<FileVersion, Error> {
    let info: Metadata = file
        .metadata()
        .map_err(|_| Error("OBSERVATION_SOURCE_UNAVAILABLE"))?;
    if !info.is_file() || info.nlink() != 1 {
        return Err(Error("UNSAFE_OBSERVATION_SOURCE"));
    }
    Ok(FileVersion {
        device: info.dev(),
        inode: info.ino(),
        size: info.len(),
        modified: (info.mtime(), info.mtime_nsec()),
        changed: (info.ctime(), info.ctime_nsec()),
        mode: info.mode(),
        uid: info.uid(),
        gid: info.gid(),
    })
}

fn validate_digest(digest: &str) -> Result<(), Error> {
    let hex = digest
        .strip_prefix("sha256:")
        .ok_or(Error("INVALID_OBSERVATION_DIGEST"))?;
    if hex.len() != 64
        || !hex
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err(Error("INVALID_OBSERVATION_DIGEST"));
    }
    Ok(())
}

/// Exact retained bytes plus a held source descriptor, never an ingestion
/// receipt or authority to mark observations complete.
pub struct CapturedFile {
    file: File,
    before: FileVersion,
    root: (u64, u64),
    name: String,
    bytes: Vec<u8>,
}

impl CapturedFile {
    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }

    /// Recheck both the held inode and current directory entry after staging and
    /// immediately before admission. It cannot exclude a hostile same-UID writer
    /// racing after this check; immutable producer ownership remains a premise.
    pub fn recheck(&self, scope: &ReadScope, budget: &mut CaptureBudget) -> Result<(), Error> {
        budget.charge(256)?;
        let root = scope
            .root
            .metadata()
            .map_err(|_| Error("OBSERVATION_SOURCE_UNAVAILABLE"))?;
        if self.root != (root.dev(), root.ino()) {
            return Err(Error("OBSERVATION_SCOPE_MISMATCH"));
        }
        if version(&self.file).map_err(|_| Error("OBSERVATION_SOURCE_CHANGED"))? != self.before
            || version(&scope.open_child(&self.name, budget)?)? != self.before
        {
            return Err(Error("OBSERVATION_SOURCE_CHANGED"));
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "tests.rs"]
mod tests;
