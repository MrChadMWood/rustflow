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
            root: RootVersion::from_metadata(&root),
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
#[derive(PartialEq, Eq)]
struct RootVersion {
    device: u64,
    inode: u64,
    mode: u32,
    uid: u32,
    gid: u32,
}
impl RootVersion {
    fn from_metadata(value: &Metadata) -> Self {
        Self {
            device: value.dev(),
            inode: value.ino(),
            mode: value.mode(),
            uid: value.uid(),
            gid: value.gid(),
        }
    }
}

pub struct CapturedFile {
    file: File,
    before: FileVersion,
    root: RootVersion,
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
        if self.root != RootVersion::from_metadata(&root) {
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

impl ReadScope {
    pub(super) fn granted(
        path: &Path,
        b: &mut flow_model::observation::Budget,
    ) -> Result<Self, Error> {
        b.bytes(path.as_os_str().len(), 2)?;
        if !path.is_absolute()
            || path.as_os_str().len() > 4096
            || path
                .as_os_str()
                .as_bytes()
                .split(|b| *b == b'/')
                .any(|p| p == b"." || p == b"..")
        {
            return Err(Error("INVALID_OBSERVATION_SCOPE"));
        }
        // Admit root, traversal transient and later entry-recheck transient once
        // against the enclosing invocation; no per-file allowance is created.
        b.work(path.components().count() + 3)?;
        b.descriptors(3)?;
        let directory = OFlags::PATH | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
        let mut root = File::from(
            open("/", directory, Mode::empty())
                .map_err(|_| Error("OBSERVATION_SOURCE_UNAVAILABLE"))?,
        );
        for part in path.components() {
            match part {
                Component::RootDir => {}
                Component::Normal(name) => {
                    root = File::from(
                        openat(&root, name, directory, Mode::empty())
                            .map_err(|_| Error("OBSERVATION_SOURCE_UNAVAILABLE"))?,
                    )
                }
                _ => return Err(Error("INVALID_OBSERVATION_SCOPE")),
            }
        }
        Ok(Self { root })
    }
    pub(super) fn root_witness(&self) -> Result<serde_json::Value, Error> {
        let m = self
            .root
            .metadata()
            .map_err(|_| Error("OBSERVATION_SOURCE_UNAVAILABLE"))?;
        Ok(
            serde_json::json!({"device":m.dev().to_string(),"inode":m.ino().to_string(),"mode":m.mode().to_string(),"uid":m.uid().to_string(),"gid":m.gid().to_string()}),
        )
    }
    pub(super) fn directory_version(&self) -> Result<serde_json::Value, Error> {
        let m = self
            .root
            .metadata()
            .map_err(|_| Error("OBSERVATION_SOURCE_UNAVAILABLE"))?;
        Ok(
            serde_json::json!({"root":self.root_witness()?,"size":m.len().to_string(),"mtime":m.mtime().to_string(),"mtime_nsec":m.mtime_nsec().to_string(),"ctime":m.ctime().to_string(),"ctime_nsec":m.ctime_nsec().to_string()}),
        )
    }
    pub(super) fn listed(
        &self,
        b: &mut flow_model::observation::Budget,
        limit: usize,
        offset: i64,
    ) -> Result<serde_json::Value, Error> {
        b.work(8)?;
        b.descriptors(3)?;
        b.memory(32768)?; // rustix directory buffer plus bounded entry temporaries.
        let cut = self.directory_version()?;
        let file = File::from(
            openat(&self.root, ".", READ | OFlags::DIRECTORY, Mode::empty())
                .map_err(|_| Error("OBSERVATION_SOURCE_UNAVAILABLE"))?,
        );
        let mut dir = rustix::fs::Dir::read_from(&file)
            .map_err(|_| Error("OBSERVATION_SOURCE_UNAVAILABLE"))?;
        dir.seek(offset)
            .map_err(|_| Error("INVALID_OBSERVATION_CURSOR"))?;
        let mut next = offset;
        let mut names = Vec::new();
        // Finite observed listing prefix; no directory EOF/absence assertion.
        for _ in 0..limit {
            b.work(1)?;
            let Some(item) = dir.next() else {
                next = 0;
                break;
            };
            let item = item.map_err(|_| Error("OBSERVATION_SOURCE_UNAVAILABLE"))?;
            next = item.offset();
            if next < 0 {
                return Err(Error("INVALID_OBSERVATION_CURSOR"));
            }
            let Ok(name) = item.file_name().to_str() else {
                continue;
            };
            b.bytes(name.len(), 3)?;
            if name.ends_with(".rf-list.json") {
                if flow_model::observation::locator(&serde_json::json!(name)).is_err() {
                    continue;
                }
                b.memory(2048)?;
                b.work(1)?;
                let observed = match self.direct(name, b).and_then(|file| version(&file)) {
                    Ok(version) => witness(&version),
                    Err(Error("OBSERVATION_SOURCE_UNAVAILABLE" | "UNSAFE_OBSERVATION_SOURCE")) => {
                        serde_json::Value::Null
                    }
                    Err(error) => return Err(error),
                };
                names.push((name.to_owned(), observed));
            }
        }
        names.sort_by(|a, b| a.0.encode_utf16().cmp(b.0.encode_utf16()));
        if cut != self.directory_version()? {
            return Err(Error("OBSERVATION_SOURCE_CHANGED"));
        }
        let candidates: Vec<_> = names
            .into_iter()
            .map(|(name, w)| serde_json::json!({"locator":name,"witness":w}))
            .collect();
        Ok(
            serde_json::json!({"candidates":candidates,"directory_version":cut,"next_offset":next.to_string()}),
        )
    }
    fn direct(&self, name: &str, b: &mut flow_model::observation::Budget) -> Result<File, Error> {
        flow_model::observation::locator(&serde_json::json!(name))?;
        b.work(2)?;
        let file = File::from(
            openat(&self.root, name, READ, Mode::empty())
                .map_err(|_| Error("OBSERVATION_SOURCE_UNAVAILABLE"))?,
        );
        version(&file)?;
        Ok(file)
    }
    pub(super) fn read_observed(
        &self,
        name: &str,
        b: &mut flow_model::observation::Budget,
    ) -> Result<CapturedFile, Error> {
        self.read_with_limit_error(name, b, "RESOURCE_LIMIT")
    }
    pub(super) fn read_indexed(
        &self,
        name: &str,
        b: &mut flow_model::observation::Budget,
    ) -> Result<CapturedFile, Error> {
        self.read_with_limit_error(name, b, "OBSERVATION_OBJECT_LIMIT")
    }
    fn read_with_limit_error(
        &self,
        name: &str,
        b: &mut flow_model::observation::Budget,
        limit_error: &'static str,
    ) -> Result<CapturedFile, Error> {
        b.descriptors(1)?;
        let mut file = self.direct(name, b)?;
        let before = version(&file)?;
        if before.size > b.object_bytes as u64 {
            return Err(Error(limit_error));
        }
        let count = before.size as usize;
        b.bytes(count, 4)?;
        b.memory(count + 512)?;
        let mut bytes = Vec::new();
        bytes
            .try_reserve_exact(count)
            .map_err(|_| Error("RESOURCE_LIMIT"))?;
        bytes.resize(count, 0);
        file.read_exact(&mut bytes)
            .map_err(|_| Error("OBSERVATION_SOURCE_CHANGED"))?;
        let mut tail = [0];
        if file
            .read(&mut tail)
            .map_err(|_| Error("OBSERVATION_SOURCE_UNAVAILABLE"))?
            != 0
        {
            return Err(Error("OBSERVATION_SOURCE_CHANGED"));
        }
        let root = self
            .root
            .metadata()
            .map_err(|_| Error("OBSERVATION_SOURCE_UNAVAILABLE"))?;
        let result = CapturedFile {
            file,
            before,
            root: RootVersion::from_metadata(&root),
            name: name.into(),
            bytes,
        };
        b.work(4)?;
        result.check(self)?;
        Ok(result)
    }
}
fn witness(v: &FileVersion) -> serde_json::Value {
    serde_json::json!({"device":v.device.to_string(),"inode":v.inode.to_string(),"size":v.size.to_string(),"mtime":v.modified.0.to_string(),"mtime_nsec":v.modified.1.to_string(),"ctime":v.changed.0.to_string(),"ctime_nsec":v.changed.1.to_string(),"mode":v.mode.to_string(),"uid":v.uid.to_string(),"gid":v.gid.to_string(),"links":"1"})
}
impl CapturedFile {
    pub(super) fn witness(&self) -> serde_json::Value {
        witness(&self.before)
    }
    pub(super) fn check(&self, scope: &ReadScope) -> Result<(), Error> {
        // Caller precharges these four fixed operations before entering the
        // final staging/commit seam; name was validated before capture.
        let root = scope
            .root
            .metadata()
            .map_err(|_| Error("OBSERVATION_SOURCE_UNAVAILABLE"))?;
        if self.root != RootVersion::from_metadata(&root) {
            return Err(Error("OBSERVATION_SCOPE_MISMATCH"));
        }
        if version(&self.file).map_err(|_| Error("OBSERVATION_SOURCE_CHANGED"))? != self.before {
            return Err(Error("OBSERVATION_SOURCE_CHANGED"));
        }
        let current = File::from(
            openat(&scope.root, self.name.as_str(), READ, Mode::empty())
                .map_err(|_| Error("OBSERVATION_SOURCE_CHANGED"))?,
        );
        if version(&current).map_err(|_| Error("OBSERVATION_SOURCE_CHANGED"))? != self.before {
            return Err(Error("OBSERVATION_SOURCE_CHANGED"));
        }
        Ok(())
    }
}
