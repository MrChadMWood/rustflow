//! Linux managed local CAS. Installation makes bytes durable, not accepted.

use crate::artifact_verification::verify_content;
use flow_model::{Error, artifact_ref::ArtifactRef, identity};
use rustix::{
    fs::{self, AtFlags, Mode, OFlags, ResolveFlags},
    io::Errno,
};
use std::{
    fs::{File, Metadata},
    io::{self, Read, Seek, Write},
    os::{fd::AsRawFd, unix::fs::MetadataExt},
    path::Path,
    time::{Duration, Instant},
};

const DIR: OFlags = OFlags::RDONLY
    .union(OFlags::DIRECTORY)
    .union(OFlags::CLOEXEC);
const BELOW: ResolveFlags = ResolveFlags::BENEATH
    .union(ResolveFlags::NO_SYMLINKS)
    .union(ResolveFlags::NO_XDEV);
const IO: Error = Error("ARTIFACT_IO");

/// The deadline of local artifact I/O that no wall-clock bound protects: none
/// in practice (a century away). The deadline is checked only between steps,
/// so it cannot interrupt a blocking read or sync. On an admitted local
/// filesystem the byte limit bounds the work, and a command that holds a claim
/// is bounded by its native fence, which refuses a completion after the lease.
/// A fixed deadline (formerly five to thirty seconds) only refused reads,
/// installs and verifications that a loaded host had finished, or reported a
/// verified input as unavailable.
pub fn unbounded_deadline() -> Instant {
    Instant::now() + Duration::from_secs(100 * 365 * 86_400)
}

/// A descriptor-relative handle to one workspace namespace below a private,
/// operator-provisioned local root. No SQL handle or exclusive owner is needed.
pub struct LocalArtifacts {
    root: File,
    workspace: String,
    objects: File,
    proc_fds: rustix::fd::OwnedFd,
}

impl LocalArtifacts {
    /// Provision the workspace subdirectory if missing; never create the root.
    /// The root and its ancestors must already be durably provisioned.
    pub fn initialize(root: &Path, workspace: &str) -> Result<Self, Error> {
        Self::open_inner(root, workspace, true)
    }

    /// Open an existing namespace without creating it or writing any content.
    pub fn open(root: &Path, workspace: &str) -> Result<Self, Error> {
        Self::open_inner(root, workspace, false)
    }

    pub(crate) fn same_namespace(&self, other: &Self) -> Result<bool, Error> {
        self.check_namespace()?;
        other.check_namespace()?;
        Ok(self.workspace == other.workspace
            && same_inode(
                &self.root.metadata().map_err(io_error)?,
                &other.root.metadata().map_err(io_error)?,
            )
            && same_inode(
                &self.objects.metadata().map_err(io_error)?,
                &other.objects.metadata().map_err(io_error)?,
            ))
    }

    fn open_inner(path: &Path, workspace: &str, create: bool) -> Result<Self, Error> {
        if !identity::is_event_id("workspace", workspace) {
            return Err(Error("INVALID_ARTIFACT_WORKSPACE"));
        }
        if !path.is_absolute() {
            return Err(Error("UNSAFE_ARTIFACT_ROOT"));
        }
        let root: File = fs::openat2(fs::CWD, path, DIR, Mode::empty(), ResolveFlags::NO_SYMLINKS)
            .map_err(path_error)?
            .into();
        root_directory(&root)?;
        crate::storage_capability::admit(&root, Error("UNSUPPORTED_ARTIFACT_FILESYSTEM"), IO)?;
        let proc_fds = fs::open("/proc/self/fd", DIR, Mode::empty()).map_err(path_error)?;
        if fs::fstatfs(&proc_fds).map_err(path_error)?.f_type != fs::PROC_SUPER_MAGIC {
            return Err(Error("UNSUPPORTED_ARTIFACT_FILESYSTEM"));
        }
        if create {
            match fs::mkdirat(&root, workspace, Mode::from_raw_mode(0o700)) {
                Ok(()) | Err(Errno::EXIST) => (),
                Err(error) => return Err(path_error(error)),
            }
        }
        let objects = open_namespace(&root, workspace)?;
        if create {
            sync(&objects)?;
            sync(&root)?;
        }
        Ok(Self {
            root,
            workspace: workspace.to_owned(),
            objects,
            proc_fds,
        })
    }

    /// Stage a stream with no public name, seal and verify it, then install
    /// without replacement. A failed or ambiguous install may leave an orphan.
    /// The input is managed artifact data, not a credential or a selected path.
    pub fn install(
        &self,
        mut source: impl Read,
        byte_limit: u64,
        deadline: Instant,
    ) -> Result<ArtifactRef, Error> {
        self.check_namespace()?;
        live(deadline)?;
        let mut stage: File = fs::openat(
            &self.objects,
            ".",
            OFlags::TMPFILE | OFlags::RDWR | OFlags::CLOEXEC,
            Mode::from_raw_mode(0o600),
        )
        .map_err(path_error)?
        .into();
        let mut hasher = identity::BlobHasher::default();
        let mut remaining = byte_limit;
        let mut buffer = [0; 64 * 1024];
        loop {
            live(deadline)?;
            let want = remaining.saturating_add(1).min(buffer.len() as u64) as usize;
            let read = source.read(&mut buffer[..want]);
            live(deadline)?;
            let count = read.map_err(|_| IO)?;
            if count == 0 {
                break;
            }
            remaining = remaining
                .checked_sub(count as u64)
                .ok_or(Error("RESOURCE_LIMIT"))?;
            let chunk = buffer[..want].get(..count).ok_or(IO)?;
            stage.write_all(chunk).map_err(io_error)?;
            hasher.update(chunk)?;
        }
        let (digest, bytes) = hasher.finish();
        let reference = ArtifactRef::local(&self.workspace, &digest, bytes)?;
        let name = self.name(&reference)?;
        fs::fchmod(&stage, Mode::from_raw_mode(0o400)).map_err(path_error)?;
        stage.rewind().map_err(io_error)?;
        verify_content(&reference, &mut stage, byte_limit, deadline)?;
        sync(&stage)?;
        let staged = stage.metadata().map_err(io_error)?;
        if !safe_blob(&staged, 0) || staged.len() != bytes {
            return Err(Error("UNSAFE_ARTIFACT"));
        }
        self.check_namespace()?;
        live(deadline)?;

        // Linux supports linking an O_TMPFILE via the procfs descriptor entry
        // for unprivileged owners. No user-supplied path is followed here.
        let fd = stage.as_raw_fd().to_string();
        let committed = match fs::linkat(
            &self.proc_fds,
            fd.as_str(),
            &self.objects,
            name.as_str(),
            AtFlags::SYMLINK_FOLLOW,
        ) {
            Ok(()) => {
                let file = self.object(&name)?;
                let installed = object_metadata(&file)?;
                if !same_inode(&staged, &installed)
                    || staged.len() != installed.len()
                    || staged.mtime() != installed.mtime()
                    || staged.mtime_nsec() != installed.mtime_nsec()
                {
                    return Err(Error("ARTIFACT_CHANGED_DURING_VERIFY"));
                }
                (file, installed)
            }
            Err(Errno::EXIST) => {
                let mut file = self.object(&name)?;
                let before = object_metadata(&file)?;
                verify_content(&reference, &mut file, byte_limit, deadline)
                    .map_err(object_collision)?;
                (file, before)
            }
            Err(error) => return Err(path_error(error)),
        };
        // A concurrent equal installer may have linked the object but not yet
        // synced the directory. Both paths must complete the durability steps.
        sync(&committed.0)?;
        sync(&self.objects)?;
        sync(&self.root)?;
        self.recheck(&name, &committed.0, &committed.1, deadline)?;
        Ok(reference)
    }

    /// Restore exact supplied bytes for a trusted local reference, without
    /// changing acceptance or repairing an existing corrupt or unsafe entry.
    /// The caller must obtain the reference from the intended retained result.
    pub fn restore_exact(
        &self,
        reference: &ArtifactRef,
        bytes: &[u8],
        byte_limit: u64,
        deadline: Instant,
    ) -> Result<(), Error> {
        self.name(reference)?;
        if bytes.len() as u64 > byte_limit {
            return Err(Error("RESOURCE_LIMIT"));
        }
        verify_content(reference, bytes, byte_limit, deadline)?;
        // An occupied entry needs no staging file. Only verified absence
        // permits staging; install still verifies an object linked by a racer.
        if self
            .verify_object(reference, byte_limit, deadline, true, true)
            .map_err(object_collision)?
        {
            return Ok(());
        }
        // The installer receives the same immutable slice we just verified,
        // not a second read of an operator-supplied file.
        self.install(bytes, byte_limit, deadline).map(|_| ())
    }

    /// Return only the bytes verified on this read, never a pathname or a
    /// handle that would require the consumer to reopen unverified content.
    /// The explicit byte limit also bounds the returned buffer.
    pub fn read_verified(
        &self,
        reference: &ArtifactRef,
        byte_limit: u64,
        deadline: Instant,
    ) -> Result<Vec<u8>, Error> {
        let mut bytes = Vec::new();
        self.copy_verified_with(reference, byte_limit, deadline, |count| {
            let size = usize::try_from(count).map_err(|_| Error("RESOURCE_LIMIT"))?;
            bytes
                .try_reserve_exact(size)
                .map_err(|_| Error("RESOURCE_LIMIT"))?;
            Ok(&mut bytes)
        })?;
        Ok(bytes)
    }

    /// Stream exact bytes into a private stage, without returning the CAS path
    /// or allocating a buffer proportional to the object. The sink may receive
    /// bytes before verification finishes; discard it on any error and do not
    /// expose it before success. The sink must bound its own blocking I/O.
    pub fn copy_verified(
        &self,
        reference: &ArtifactRef,
        sink: impl Write,
        byte_limit: u64,
        deadline: Instant,
    ) -> Result<(), Error> {
        self.copy_verified_with(reference, byte_limit, deadline, |_| Ok(sink))
    }

    fn copy_verified_with<W: Write>(
        &self,
        reference: &ArtifactRef,
        byte_limit: u64,
        deadline: Instant,
        sink: impl FnOnce(u64) -> Result<W, Error>,
    ) -> Result<(), Error> {
        let name = self.name(reference)?;
        let count = reference.byte_count();
        if count > byte_limit {
            return Err(Error("RESOURCE_LIMIT"));
        }
        self.check_namespace()?;
        live(deadline)?;
        let mut file = self.object(&name)?;
        let before = object_metadata(&file)?;
        if before.len() != count {
            return Err(Error("ARTIFACT_LENGTH_MISMATCH"));
        }
        let mut sink = sink(count)?;
        verify_content(
            reference,
            Capture {
                file: &mut file,
                sink: &mut sink,
                remaining: count,
            },
            byte_limit,
            deadline,
        )?;
        sink.flush().map_err(io_error)?;
        self.recheck(&name, &file, &before, deadline)
    }

    /// Verify the exact object and complete its durability steps without
    /// buffering its contents. The configured namespace must remain immutable
    /// and excluded from collection through acceptance and retention.
    pub fn verify_durable(
        &self,
        reference: &ArtifactRef,
        byte_limit: u64,
        deadline: Instant,
    ) -> Result<(), Error> {
        self.verify_object(reference, byte_limit, deadline, true, false)
            .map(|_| ())
    }

    /// Observe exact bytes without buffering or syncing. Only an absent entry
    /// in the configured namespace is `false`; other failures are errors.
    pub(crate) fn observe_exact(
        &self,
        reference: &ArtifactRef,
        deadline: Instant,
    ) -> Result<bool, Error> {
        self.verify_object(reference, reference.byte_count(), deadline, false, true)
    }

    fn verify_object(
        &self,
        reference: &ArtifactRef,
        byte_limit: u64,
        deadline: Instant,
        durable: bool,
        observe_missing: bool,
    ) -> Result<bool, Error> {
        let name = self.name(reference)?;
        self.check_namespace()?;
        live(deadline)?;
        let entry = match self.object_entry(&name) {
            Err(Error("ARTIFACT_UNAVAILABLE")) if observe_missing => {
                self.check_namespace()?;
                live(deadline)?;
                return Ok(false);
            }
            entry => entry?,
        };
        let mut file = self.open_object_entry(&entry)?;
        let before = object_metadata(&file)?;
        if before.len() != reference.byte_count() {
            return Err(Error("ARTIFACT_LENGTH_MISMATCH"));
        }
        verify_content(reference, &mut file, byte_limit, deadline)?;
        if durable {
            sync(&file)?;
            sync(&self.objects)?;
            sync(&self.root)?;
        }
        self.recheck(&name, &file, &before, deadline)?;
        Ok(true)
    }

    fn name(&self, reference: &ArtifactRef) -> Result<String, Error> {
        let name = reference
            .local_blob_name()
            .ok_or(Error("ARTIFACT_BACKEND_MISMATCH"))?;
        if reference.workspace_id() != self.workspace {
            return Err(Error("ARTIFACT_WORKSPACE_MISMATCH"));
        }
        Ok(name)
    }

    fn object(&self, name: &str) -> Result<File, Error> {
        // Inspect an O_PATH descriptor before opening for I/O. A planted
        // special file must not be opened; reopen only the verified inode.
        let entry = self.object_entry(name)?;
        self.open_object_entry(&entry)
    }

    fn open_object_entry(&self, entry: &File) -> Result<File, Error> {
        let before = object_metadata(entry)?;
        let fd = entry.as_raw_fd().to_string();
        let file = fs::openat(
            &self.proc_fds,
            fd.as_str(),
            OFlags::RDONLY | OFlags::CLOEXEC,
            Mode::empty(),
        )
        .map(File::from)
        .map_err(path_error)?;
        if !unchanged(&before, &object_metadata(&file)?) {
            return Err(Error("ARTIFACT_CHANGED_DURING_VERIFY"));
        }
        Ok(file)
    }

    fn object_entry(&self, name: &str) -> Result<File, Error> {
        fs::openat2(
            &self.objects,
            name,
            OFlags::PATH | OFlags::CLOEXEC,
            Mode::empty(),
            BELOW,
        )
        .map(File::from)
        .map_err(path_error)
    }

    fn check_namespace(&self) -> Result<(), Error> {
        root_directory(&self.root)?;
        let current = open_namespace(&self.root, &self.workspace)?;
        if !same_inode(
            &self.objects.metadata().map_err(io_error)?,
            &current.metadata().map_err(io_error)?,
        ) {
            return Err(Error("ARTIFACT_NAMESPACE_CHANGED"));
        }
        Ok(())
    }

    fn recheck(
        &self,
        name: &str,
        file: &File,
        before: &Metadata,
        deadline: Instant,
    ) -> Result<(), Error> {
        if !unchanged(before, &object_metadata(file)?)
            || !unchanged(before, &object_metadata(&self.object_entry(name)?)?)
        {
            return Err(Error("ARTIFACT_CHANGED_DURING_VERIFY"));
        }
        self.check_namespace()?;
        live(deadline)
    }
}

struct Capture<'a, W> {
    file: &'a mut File,
    sink: W,
    remaining: u64,
}

impl<W: Write> Read for Capture<'_, W> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        let count = self.file.read(buffer)?;
        // A probe beyond the declaration must fail verification, and must not
        // be written to the sink.
        if let Some(remaining) = self.remaining.checked_sub(count as u64) {
            if count != 0 {
                self.sink.write_all(&buffer[..count])?;
            }
            self.remaining = remaining;
        }
        Ok(count)
    }
}

fn object_collision(error: Error) -> Error {
    match error.0 {
        "ARTIFACT_LENGTH_MISMATCH" | "ARTIFACT_DIGEST_MISMATCH" => {
            Error("ARTIFACT_OBJECT_COLLISION")
        }
        _ => error,
    }
}

fn open_namespace(root: &File, name: &str) -> Result<File, Error> {
    let directory = fs::openat2(root, name, DIR, Mode::empty(), BELOW)
        .map(File::from)
        .map_err(path_error)?;
    safe_directory(&directory)?;
    Ok(directory)
}

/// The user's existing root is accepted whatever its owner and mode (a
/// world-readable `0755` root included); only the namespace and objects
/// RustFlow creates below it keep their private modes.
fn root_directory(file: &File) -> Result<(), Error> {
    if !file.metadata().map_err(io_error)?.is_dir() {
        return Err(Error("UNSAFE_ARTIFACT_ROOT"));
    }
    Ok(())
}

fn safe_directory(file: &File) -> Result<(), Error> {
    let meta = file.metadata().map_err(io_error)?;
    if !meta.is_dir() || !owned_mode(&meta, 0o700) {
        return Err(Error("UNSAFE_ARTIFACT_ROOT"));
    }
    Ok(())
}

fn object_metadata(file: &File) -> Result<Metadata, Error> {
    let meta = file.metadata().map_err(io_error)?;
    if !safe_blob(&meta, 1) {
        return Err(Error("UNSAFE_ARTIFACT"));
    }
    Ok(meta)
}

fn owned_mode(meta: &Metadata, mode: u32) -> bool {
    meta.uid() == rustix::process::geteuid().as_raw() && meta.mode() & 0o7777 == mode
}

fn safe_blob(meta: &Metadata, links: u64) -> bool {
    meta.is_file() && meta.nlink() == links && owned_mode(meta, 0o400)
}

fn same_inode(a: &Metadata, b: &Metadata) -> bool {
    (a.dev(), a.ino()) == (b.dev(), b.ino())
}

fn unchanged(a: &Metadata, b: &Metadata) -> bool {
    same_inode(a, b)
        && (
            a.len(),
            a.mtime(),
            a.mtime_nsec(),
            a.ctime(),
            a.ctime_nsec(),
        ) == (
            b.len(),
            b.mtime(),
            b.mtime_nsec(),
            b.ctime(),
            b.ctime_nsec(),
        )
}

fn live(deadline: Instant) -> Result<(), Error> {
    if Instant::now() >= deadline {
        return Err(Error("ARTIFACT_DEADLINE"));
    }
    Ok(())
}

fn sync(file: &File) -> Result<(), Error> {
    file.sync_all().map_err(io_error)
}

fn path_error(error: Errno) -> Error {
    match error {
        Errno::NOSPC | Errno::DQUOT => Error("RESOURCE_LIMIT"),
        Errno::NOENT => Error("ARTIFACT_UNAVAILABLE"),
        Errno::LOOP | Errno::XDEV => Error("UNSAFE_ARTIFACT_PATH"),
        Errno::NOSYS | Errno::OPNOTSUPP | Errno::INVAL => Error("UNSUPPORTED_ARTIFACT_FILESYSTEM"),
        _ => IO,
    }
}

fn io_error(error: io::Error) -> Error {
    error
        .raw_os_error()
        .map(Errno::from_raw_os_error)
        .map_or(IO, path_error)
}
