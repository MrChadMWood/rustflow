//! Private exact local authority. No catalog, export, or lifecycle route calls this yet.

use std::{
    fs::File,
    io::{self, Read, Write},
    os::unix::ffi::OsStrExt,
    path::{Path, PathBuf},
};

use rustix::{
    fs::{self, AtFlags, Dir, FileType, Mode, OFlags, Stat},
    io::Errno,
};
use serde::Serialize;

use super::{CommandError, Connection, Deployment, OpenFlags, Result, SqliteTaskStore, valid_key};
use crate::native_history::HistoryArchive;

const LOCK: &str = ".rustflow-history.lock";
const MARKER: &str = ".rustflow-history.managed";
const SIDECAR: &str = "history-scope.sqlite";
const APPLICATION_ID: i32 = 0x5246_4853;
const VERSION: i32 = 1;
const MAX_BINDING_BYTES: usize = 32 * 1024;

fn io_error(value: impl Into<io::Error>) -> CommandError {
    CommandError::Io(value.into())
}

fn exact_locator(path: &Path) -> bool {
    let bytes = path.as_os_str().as_bytes();
    bytes.len() <= 4095
        && path.to_str().is_some()
        && bytes.first() == Some(&b'/')
        && bytes[1..]
            .split(|b| *b == b'/')
            .all(|c| !c.is_empty() && c != b"." && c != b".." && !c.contains(&0))
}

fn open_directory(path: &Path) -> Result<File> {
    let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    let mut dir = fs::open("/", flags, Mode::empty()).map_err(io_error)?;
    for component in path.iter().skip(1) {
        dir = fs::openat(&dir, component, flags, Mode::empty()).map_err(io_error)?;
    }
    Ok(dir.into())
}

fn dir_stat(dir: &File) -> Result<Stat> {
    let stat = fs::fstat(dir).map_err(io_error)?;
    if stat.st_uid != rustix::process::geteuid().as_raw() || stat.st_mode & 0o022 != 0 {
        return Err(CommandError::Format);
    }
    Ok(stat)
}

fn regular(stat: Stat) -> Result<Stat> {
    if FileType::from_raw_mode(stat.st_mode) != FileType::RegularFile
        || stat.st_uid != rustix::process::geteuid().as_raw()
        || stat.st_nlink != 1
        || stat.st_mode & 0o022 != 0
    {
        return Err(CommandError::Format);
    }
    Ok(stat)
}

fn entry(dir: &File, name: impl AsRef<Path>) -> Result<Stat> {
    let stat = fs::statat(dir, name.as_ref(), AtFlags::SYMLINK_NOFOLLOW).map_err(io_error)?;
    regular(stat)
}

fn absent(dir: &File, name: &str) -> Result<bool> {
    match fs::statat(dir, name, AtFlags::SYMLINK_NOFOLLOW) {
        Ok(_) => Ok(false),
        Err(Errno::NOENT) => Ok(true),
        Err(err) => Err(io_error(err)),
    }
}

fn empty_except(dir: &File, allowed: &[&[u8]]) -> Result<()> {
    for item in Dir::read_from(dir).map_err(io_error)? {
        let item = item.map_err(io_error)?;
        if !allowed.contains(&item.file_name().to_bytes())
            && !matches!(item.file_name().to_bytes(), b"." | b"..")
        {
            return Err(CommandError::Format);
        }
    }
    Ok(())
}

const FILE_FLAGS: OFlags = OFlags::NOFOLLOW
    .union(OFlags::CLOEXEC)
    .union(OFlags::NONBLOCK);

fn create_file(dir: &File, name: &str) -> std::result::Result<File, Errno> {
    fs::openat(
        dir,
        name,
        FILE_FLAGS | OFlags::RDWR | OFlags::CREATE | OFlags::EXCL,
        Mode::RUSR | Mode::WUSR,
    )
    .map(File::from)
}

#[derive(PartialEq, Eq, Serialize)]
struct Identity {
    dev: u64,
    ino: u64,
}

impl From<Stat> for Identity {
    fn from(stat: Stat) -> Self {
        Self {
            dev: stat.st_dev,
            ino: stat.st_ino,
        }
    }
}

struct DestinationLock {
    path: PathBuf,
    dir: File,
    lock: File,
}

impl DestinationLock {
    fn acquire(path: &Path, create: bool) -> Result<Self> {
        if !exact_locator(path) {
            return Err(CommandError::Format);
        }
        let dir = open_directory(path)?;
        dir_stat(&dir)?;
        let open =
            || fs::openat(&dir, LOCK, FILE_FLAGS | OFlags::RDWR, Mode::empty()).map(File::from);
        let lock = if create {
            match create_file(&dir, LOCK) {
                Err(Errno::EXIST) => open(),
                result => result,
            }
        } else {
            open()
        }
        .map_err(io_error)?;
        regular(fs::fstat(&lock).map_err(io_error)?)?;
        lock.try_lock().map_err(io_error)?;
        let guard = Self {
            path: path.into(),
            dir,
            lock,
        };
        guard.verify()?;
        if create {
            guard.lock.sync_all().map_err(io_error)?;
            guard.dir.sync_all().map_err(io_error)?;
        }
        Ok(guard)
    }

    fn verify(&self) -> Result<(Identity, Identity)> {
        let dest = Identity::from(dir_stat(&self.dir)?);
        let lock = regular(fs::fstat(&self.lock).map_err(io_error)?)?;
        if lock.st_size != 0
            || dest != dir_stat(&open_directory(&self.path)?)?.into()
            || Identity::from(lock) != entry(&self.dir, LOCK)?.into()
        {
            return Err(CommandError::Format);
        }
        Ok((dest, lock.into()))
    }
}

/// Shared lock and marker oracle for the future unregistered publisher. It
/// must hold this through its rename and last directory sync, even without an
/// archive selection. Any marker entry (including a torn or invalid one) denies.
pub(super) struct UnregisteredGuard(DestinationLock);

impl UnregisteredGuard {
    pub(super) fn acquire(destination: &Path) -> Result<Self> {
        let guard = Self(DestinationLock::acquire(destination, true)?);
        guard.verify()?;
        Ok(guard)
    }

    pub(super) fn verify(&self) -> Result<()> {
        self.0.verify()?;
        if !absent(&self.0.dir, MARKER)? {
            return Err(io_error(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "managed history destination",
            )));
        }
        Ok(())
    }
}

#[derive(Clone, Serialize)]
pub(super) struct Locators {
    pub(super) native: PathBuf,
    pub(super) archive: PathBuf,
    pub(super) destination: PathBuf,
    pub(super) control: PathBuf,
}

impl Locators {
    fn validate(&self) -> Result<()> {
        let dirs = [&self.archive, &self.destination, &self.control];
        if !exact_locator(&self.native)
            || dirs.iter().enumerate().any(|(i, path)| {
                !exact_locator(path)
                    || self.native.starts_with(path)
                    || dirs
                        .iter()
                        .enumerate()
                        .any(|(j, other)| i != j && path.starts_with(other))
            })
        {
            return Err(CommandError::Format);
        }
        Ok(())
    }
}

#[derive(Serialize)]
struct Binding<'a> {
    scope: &'a str,
    deployment: &'a Deployment,
    paths: &'a Locators,
    native: Identity,
    archive: Identity,
    destination: Identity,
    control: Identity,
    lock: Identity,
    marker: Identity,
    sidecar: Identity,
}

struct OpenScope {
    paths: Locators,
    guard: DestinationLock,
    archive: File,
    control: File,
}

impl OpenScope {
    fn open(paths: Locators, create_lock: bool) -> Result<Self> {
        paths.validate()?;
        let guard = DestinationLock::acquire(&paths.destination, create_lock)?;
        let archive = open_directory(&paths.archive)?;
        let control = open_directory(&paths.control)?;
        let opened = Self {
            paths,
            guard,
            archive,
            control,
        };
        opened.directories()?;
        Ok(opened)
    }

    fn directories(&self) -> Result<(Identity, Identity, Identity, Identity)> {
        let (dest, lock) = self.guard.verify()?;
        let archive = Identity::from(dir_stat(&self.archive)?);
        let ctl = dir_stat(&self.control)?;
        let control = Identity::from(ctl);
        if ctl.st_mode & 0o077 != 0
            || archive == dest
            || archive == control
            || dest == control
            || archive != dir_stat(&open_directory(&self.paths.archive)?)?.into()
            || control != dir_stat(&open_directory(&self.paths.control)?)?.into()
        {
            return Err(CommandError::Format);
        }
        Ok((dest, lock, archive, control))
    }

    fn native_identity(&self) -> Result<Identity> {
        // Do not open/close a separate regular FD on a native SQLite database:
        // POSIX record locks held by SQLite elsewhere in this process matter.
        let parent = self.paths.native.parent().ok_or(CommandError::Format)?;
        let name = self.paths.native.file_name().ok_or(CommandError::Format)?;
        Ok(entry(&open_directory(parent)?, name)?.into())
    }

    fn native(&self, expected: &Deployment, read_only: bool) -> Result<SqliteTaskStore> {
        let id = self.native_identity()?;
        let store = if read_only {
            SqliteTaskStore::open_read_only(&self.paths.native)?
        } else {
            SqliteTaskStore::open(&self.paths.native)?
        };
        super::require_active(&store.conn, expected)?;
        if store.deployment != *expected || self.native_identity()? != id {
            return Err(CommandError::Format);
        }
        Ok(store)
    }

    fn binding(&self, scope: &str, deployment: &Deployment) -> Result<Vec<u8>> {
        let (destination, lock, archive, control) = self.directories()?;
        let marker = entry(&self.guard.dir, MARKER)?;
        if marker.st_size != 32 {
            return Err(CommandError::Format);
        }
        let marker_file = fs::openat(
            &self.guard.dir,
            MARKER,
            FILE_FLAGS | OFlags::RDONLY,
            Mode::empty(),
        )
        .map(File::from)
        .map_err(io_error)?;
        let mut bytes = Vec::new();
        (&marker_file)
            .take(33)
            .read_to_end(&mut bytes)
            .map_err(io_error)?;
        if bytes != scope.as_bytes()
            || Identity::from(marker) != regular(fs::fstat(&marker_file).map_err(io_error)?)?.into()
        {
            return Err(CommandError::Format);
        }
        let binding = Binding {
            scope,
            deployment,
            paths: &self.paths,
            native: self.native_identity()?,
            archive,
            destination,
            control,
            lock,
            marker: marker.into(),
            sidecar: entry(&self.control, SIDECAR)?.into(),
        };
        let bytes = serde_json::to_vec(&binding).map_err(|_| CommandError::Format)?;
        if bytes.len() > MAX_BINDING_BYTES {
            return Err(CommandError::Format);
        }
        Ok(bytes)
    }

    fn sidecar(&self, access: OpenFlags) -> Result<Connection> {
        // SQLite opens its own file/journal by name. Locators are checked
        // before and after attachment under the lock; this is not a VFS for
        // concurrently adversarial path mutation.
        let conn = Connection::open_with_flags(
            self.paths.control.join(SIDECAR),
            access | OpenFlags::SQLITE_OPEN_NOFOLLOW,
        )?;
        conn.busy_timeout(std::time::Duration::ZERO)?;
        conn.set_limit(rusqlite::limits::Limit::SQLITE_LIMIT_LENGTH, 64 * 1024)?;
        conn.execute_batch("PRAGMA trusted_schema=OFF; PRAGMA synchronous=FULL;")?;
        let mode: String = conn.pragma_query_value(None, "journal_mode", |row| row.get(0))?;
        if mode != "delete" {
            return Err(CommandError::Format);
        }
        Ok(conn)
    }
}

/// Enroll only a fresh pairing under the same lock the unregistered path
/// will use. A failure after creating the marker is not a retry-as-unmanaged
/// grant. No files are removed; incomplete enrollment requires reconciliation.
pub(super) fn enroll(paths: Locators, deployment: &Deployment) -> Result<String> {
    if !valid_key(&deployment.namespace) || !valid_key(&deployment.incarnation) {
        return Err(CommandError::Format);
    }
    let opened = OpenScope::open(paths, true)?;
    empty_except(&opened.guard.dir, &[LOCK.as_bytes()])?;
    empty_except(&opened.archive, &[])?;
    empty_except(&opened.control, &[])?;
    opened.native(deployment, true)?;
    let scope: String = Connection::open_in_memory()?.query_row(
        "SELECT lower(hex(randomblob(16)))",
        [],
        |row| row.get(0),
    )?;
    let mut marker = create_file(&opened.guard.dir, MARKER).map_err(io_error)?;
    marker.write_all(scope.as_bytes()).map_err(io_error)?;
    marker.sync_all().map_err(io_error)?;
    opened.guard.dir.sync_all().map_err(io_error)?;
    opened.archive.sync_all().map_err(io_error)?;

    // Close the creation FD before SQLite attaches to avoid affecting its
    // record locks. No replace or implicit create on subsequent opens.
    drop(create_file(&opened.control, SIDECAR).map_err(io_error)?);
    let binding = opened.binding(&scope, deployment)?;
    let mut conn = opened.sidecar(OpenFlags::SQLITE_OPEN_READ_WRITE)?;
    let tx = conn.transaction_with_behavior(super::TransactionBehavior::Immediate)?;
    tx.pragma_update(None, "application_id", APPLICATION_ID)?;
    tx.pragma_update(None, "user_version", VERSION)?;
    tx.execute_batch(
        "CREATE TABLE enrollment (
             singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
             binding BLOB NOT NULL
         ) STRICT;",
    )?;
    tx.execute("INSERT INTO enrollment VALUES (1, ?1)", [&binding])?;
    tx.commit()?;
    conn.close().map_err(|(_, err)| err)?;
    opened.control.sync_all().map_err(io_error)?;
    if opened.binding(&scope, deployment)? != binding {
        return Err(CommandError::Format);
    }
    Ok(scope)
}

/// Non-cloneable lock lifetime. All future scoped effects must be inside it;
/// this type does not authorize a root switch or restored activation.
pub(super) struct ScopeGuard {
    opened: OpenScope,
    scope: String,
    deployment: Deployment,
    binding: Vec<u8>,
    archive: HistoryArchive,
}

impl ScopeGuard {
    pub(super) fn acquire(paths: Locators, scope: &str, deployment: &Deployment) -> Result<Self> {
        if !valid_key(&deployment.namespace)
            || !valid_key(&deployment.incarnation)
            || scope.len() != 32
            || !scope
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(CommandError::Format);
        }
        let opened = OpenScope::open(paths, false)?;
        let binding = opened.binding(scope, deployment)?;
        let conn = opened.sidecar(OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        let app: i32 = conn.pragma_query_value(None, "application_id", |row| row.get(0))?;
        let version: i32 = conn.pragma_query_value(None, "user_version", |row| row.get(0))?;
        if (app, version) != (APPLICATION_ID, VERSION) {
            return Err(CommandError::Format);
        }
        let matched: bool = conn.query_row(
            "SELECT binding = ?1 FROM enrollment WHERE singleton = 1",
            [&binding],
            |row| row.get(0),
        )?;
        conn.close().map_err(|(_, err)| err)?;
        if !matched || opened.binding(scope, deployment)? != binding {
            return Err(CommandError::Format);
        }
        opened.native(deployment, true)?;
        // Also cover reopening a committed enrollment whose final directory
        // sync was not confirmed. An invalid or absent binding still refuses.
        opened.control.sync_all().map_err(io_error)?;
        let archive =
            HistoryArchive::from_bound_directory(opened.archive.try_clone().map_err(io_error)?);
        Ok(Self {
            opened,
            scope: scope.into(),
            deployment: deployment.clone(),
            binding,
            archive,
        })
    }

    pub(super) fn verify(&self) -> Result<()> {
        if self.opened.binding(&self.scope, &self.deployment)? != self.binding {
            return Err(CommandError::Format);
        }
        Ok(())
    }

    pub(super) fn open_active_native(&self, read_only: bool) -> Result<SqliteTaskStore> {
        self.verify()?;
        let native = self.opened.native(&self.deployment, read_only)?;
        self.verify()?;
        Ok(native)
    }

    pub(super) fn directories(&self) -> Result<(&HistoryArchive, &File)> {
        self.verify()?;
        Ok((&self.archive, &self.opened.guard.dir))
    }
}

#[cfg(test)]
mod tests;
