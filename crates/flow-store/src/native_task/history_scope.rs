//! Owner-private Linux SQLite archive and managed catalog authority.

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

use super::outbox::{HistoryReservation, load_batch};
use super::{CommandError, Connection, Deployment, OpenFlags, Result, SqliteTaskStore, valid_key};
use crate::advisory_lock::Locked;
use crate::native_history::{
    HistoryArchive, HistoryOutbox, MANAGED_MARKER as MARKER, PackedHistoryReferences,
    compaction::ordered_acks,
};
use flow_model::{identity::blob_digest, native_history::ObjectPin};

const LOCK: &str = ".rustflow-history.lock";
const SIDECAR: &str = "history-scope.sqlite";
const APPLICATION_ID: i32 = 0x5246_4853;
const VERSION: i32 = 2;
const MAX_BINDING_BYTES: usize = 32 * 1024;

// The sidecar format is chosen by the trusted constructor, never by sniffing
// a file or by building a unit-test binary.
#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(i32)]
enum SidecarFormat {
    Managed = VERSION,
    #[cfg(test)]
    RestoreFixture = 3,
    #[cfg(test)]
    PreparedRestoreFixture = 4,
    #[cfg(test)]
    PackedCatalogFixture = 5,
}

impl SidecarFormat {
    fn packed_fixture(self) -> bool {
        #[cfg(test)]
        if self == Self::PackedCatalogFixture {
            return true;
        }
        false
    }
}

#[cfg(test)]
impl SidecarFormat {
    fn has_restore(self) -> bool {
        matches!(self, Self::RestoreFixture | Self::PreparedRestoreFixture)
    }
}

mod catalog;
mod local_archive;
pub use super::CatalogSuppliedInputSelection;
pub use catalog::packed::packed_run_detail;
pub use catalog::retention::{
    ArchiveRootInventory, CatalogArchiveRoot, HistoryReference, HistoryRoot, HistoryRootReferences,
    PendingExport, PublishedRoot, RetainedHistoryPins, RetentionReport,
    read_archive_root_inventory, read_retention_report,
};
pub use catalog::{
    CatalogCandidate, CatalogCapturePublication, CatalogFrontend, CatalogObservation,
    CatalogObservationSelection, CatalogPublicationError, CatalogRequest,
};
pub use local_archive::LocalHistoryArchive;

#[cfg(test)]
pub(super) mod restore_handoff;

fn io_error(value: impl Into<io::Error>) -> CommandError {
    CommandError::Io(value.into())
}

impl From<io::Error> for CommandError {
    fn from(value: io::Error) -> Self {
        Self::Io(value)
    }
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
    regular_links(stat, 1)
}

fn regular_links(stat: Stat, links: u8) -> Result<Stat> {
    if FileType::from_raw_mode(stat.st_mode) != FileType::RegularFile
        || stat.st_uid != rustix::process::geteuid().as_raw()
        || u8::try_from(stat.st_nlink).ok() != Some(links)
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
#[cfg_attr(test, derive(serde::Deserialize))]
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
    lock: Locked<File>,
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
        let lock = Locked::exclusive(lock).map_err(io_error)?;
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
        let lock = regular(fs::fstat(&*self.lock).map_err(io_error)?)?;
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
pub struct UnregisteredGuard(DestinationLock);

impl UnregisteredGuard {
    pub fn require_empty(&self) -> Result<()> {
        empty_except(&self.0.dir, &[LOCK.as_bytes()])
    }

    pub fn acquire(destination: &Path) -> Result<Self> {
        let guard = Self(DestinationLock::acquire(destination, true)?);
        guard.verify()?;
        Ok(guard)
    }

    /// Pin an existing unregistered destination without creating a lock or
    /// running publication or recovery.
    pub fn inspect(destination: &Path) -> Result<Self> {
        let guard = Self(DestinationLock::acquire(destination, false)?);
        guard.verify()?;
        Ok(guard)
    }

    pub fn verify(&self) -> Result<()> {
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

/// Absolute locators from trusted owner configuration, not a catalog or request.
#[derive(Clone, Serialize)]
pub struct Locators {
    pub native: PathBuf,
    pub archive: PathBuf,
    pub destination: PathBuf,
    pub control: PathBuf,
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
    destination_marker: Identity,
    archive_marker: Identity,
    native_marker: Identity,
    sidecar: Identity,
}

struct OpenScope {
    paths: Locators,
    guard: DestinationLock,
    archive: File,
    control: File,
    native_parent: File,
    native_marker: String,
    format: SidecarFormat,
}

fn native_marker(path: &Path) -> Result<String> {
    let name = path.file_name().ok_or(CommandError::Format)?;
    let digest = blob_digest(name.as_bytes());
    Ok(format!(
        ".rustflow-history-{}.managed",
        &digest["sha256:".len()..]
    ))
}

impl OpenScope {
    fn open(paths: Locators, create_lock: bool) -> Result<Self> {
        Self::open_format(paths, create_lock, SidecarFormat::Managed)
    }

    fn open_format(paths: Locators, create_lock: bool, format: SidecarFormat) -> Result<Self> {
        paths.validate()?;
        let guard = DestinationLock::acquire(&paths.destination, create_lock)?;
        let archive = open_directory(&paths.archive)?;
        let control = open_directory(&paths.control)?;
        let native_parent = open_directory(paths.native.parent().ok_or(CommandError::Format)?)?;
        dir_stat(&native_parent)?;
        let native_marker = native_marker(&paths.native)?;
        let opened = Self {
            paths,
            guard,
            archive,
            control,
            native_parent,
            native_marker,
            format,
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
        if Identity::from(dir_stat(&self.native_parent)?)
            != dir_stat(&open_directory(parent)?)?.into()
        {
            return Err(CommandError::Format);
        }
        Ok(entry(
            &self.native_parent,
            self.paths.native.file_name().ok_or(CommandError::Format)?,
        )?
        .into())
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
        let binding = Binding {
            scope,
            deployment,
            paths: &self.paths,
            native: self.native_identity()?,
            archive,
            destination,
            control,
            lock,
            destination_marker: read_marker(&self.guard.dir, MARKER, scope)?,
            archive_marker: read_marker(&self.archive, MARKER, scope)?,
            native_marker: read_marker(&self.native_parent, &self.native_marker, scope)?,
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
        conn.execute_batch(
            "PRAGMA trusted_schema=OFF; PRAGMA synchronous=FULL; PRAGMA foreign_keys=ON;",
        )?;
        let mode: String = conn.pragma_query_value(None, "journal_mode", |row| row.get(0))?;
        if mode != "delete" {
            return Err(CommandError::Format);
        }
        Ok(conn)
    }

    fn check_enrollment(&self, binding: &[u8]) -> Result<()> {
        // Recover a hot sidecar journal before comparing the enrollment.
        let conn = self.sidecar(OpenFlags::SQLITE_OPEN_READ_WRITE)?;
        self.verify_enrollment(&conn, binding)?;
        conn.close().map_err(|(_, err)| err)?;
        Ok(())
    }

    fn verify_enrollment(&self, conn: &Connection, binding: &[u8]) -> Result<()> {
        let app: i32 = conn.pragma_query_value(None, "application_id", |row| row.get(0))?;
        let version: i32 = conn.pragma_query_value(None, "user_version", |row| row.get(0))?;
        if (app, version) != (APPLICATION_ID, self.format as i32) {
            return Err(CommandError::Format);
        }
        let matched: bool = conn.query_row(
            "SELECT binding = ?1 FROM enrollment WHERE singleton = 1",
            [binding],
            |row| row.get(0),
        )?;
        if !matched {
            return Err(CommandError::Format);
        }
        Ok(())
    }
}

fn write_marker(dir: &File, name: &str, scope: &str) -> Result<()> {
    write_sealed_file(dir, name, scope.as_bytes()).map(drop)
}

fn write_sealed_file(dir: &File, name: &str, bytes: &[u8]) -> Result<Identity> {
    let mut marker = create_file(dir, name).map_err(io_error)?;
    marker.write_all(bytes)?;
    marker.sync_all()?;
    dir.sync_all()?;
    Ok(regular(fs::fstat(&marker).map_err(io_error)?)?.into())
}

fn read_marker(dir: &File, name: &str, scope: &str) -> Result<Identity> {
    read_marker_links(dir, name, scope, 1)
}

fn read_marker_links(dir: &File, name: &str, scope: &str, links: u8) -> Result<Identity> {
    let (marker, bytes) = read_marker_bytes(dir, name, links, 33)?;
    if bytes != scope.as_bytes() {
        return Err(CommandError::Format);
    }
    Ok(marker)
}

fn read_marker_bytes(dir: &File, name: &str, links: u8, limit: u64) -> Result<(Identity, Vec<u8>)> {
    let stat = fs::statat(dir, name, AtFlags::SYMLINK_NOFOLLOW).map_err(io_error)?;
    let marker = Identity::from(regular_links(stat, links)?);
    let file: File = fs::openat(dir, name, FILE_FLAGS | OFlags::RDONLY, Mode::empty())
        .map_err(io_error)?
        .into();
    let mut bytes = Vec::new();
    (&file).take(limit).read_to_end(&mut bytes)?;
    if marker != regular_links(fs::fstat(&file).map_err(io_error)?, links)?.into() {
        return Err(CommandError::Format);
    }
    Ok((marker, bytes))
}

/// Enroll only a fresh pairing under the same lock the unregistered path
/// will use. A failure after creating the marker is not a retry-as-unmanaged
/// grant. No files are removed; incomplete enrollment requires reconciliation.
pub fn enroll(paths: Locators, deployment: &Deployment) -> Result<String> {
    enroll_format(paths, deployment, SidecarFormat::Managed)
}

fn enroll_format(
    paths: Locators,
    deployment: &Deployment,
    format: SidecarFormat,
) -> Result<String> {
    if !valid_key(&deployment.namespace) || !valid_key(&deployment.incarnation) {
        return Err(CommandError::Format);
    }
    let opened = OpenScope::open_format(paths, true, format)?;
    // Serialize against another destination enrolling the same archive,
    // and against an unscoped archive writer already using it.
    let _archive = Locked::exclusive(&opened.archive).map_err(io_error)?;
    empty_except(&opened.guard.dir, &[LOCK.as_bytes()])?;
    empty_except(&opened.archive, &[])?;
    empty_except(&opened.control, &[])?;
    let native_identity = opened.native_identity()?;
    let store = opened.native(deployment, true)?;
    let existing: bool =
        store
            .conn
            .query_row("SELECT EXISTS (SELECT 1 FROM history_batch)", [], |row| {
                row.get(0)
            })?;
    if existing || opened.native_identity()? != native_identity {
        return Err(CommandError::Format);
    }
    let scope: String = Connection::open_in_memory()?.query_row(
        "SELECT lower(hex(randomblob(16)))",
        [],
        |row| row.get(0),
    )?;
    // CREATE EXCL: a second pairing for this native file cannot win even
    // when it shares neither the destination nor the archive.
    write_marker(&opened.native_parent, &opened.native_marker, &scope)?;
    write_marker(&opened.guard.dir, MARKER, &scope)?;
    write_marker(&opened.archive, MARKER, &scope)?;

    // Close the creation FD before SQLite attaches to avoid affecting its
    // record locks. No replace or implicit create on subsequent opens.
    drop(create_file(&opened.control, SIDECAR).map_err(io_error)?);
    let binding = opened.binding(&scope, deployment)?;
    if opened.native_identity()? != native_identity {
        return Err(CommandError::Format);
    }
    let mut conn = opened.sidecar(OpenFlags::SQLITE_OPEN_READ_WRITE)?;
    let tx = conn.transaction_with_behavior(super::TransactionBehavior::Immediate)?;
    tx.pragma_update(None, "application_id", APPLICATION_ID)?;
    tx.pragma_update(None, "user_version", format as i32)?;
    tx.execute_batch(
        "CREATE TABLE enrollment (
             singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
             binding BLOB NOT NULL
         ) STRICT;",
    )?;
    tx.execute_batch(catalog::SCHEMA)?;
    #[cfg(test)]
    {
        if format.has_restore() || format == SidecarFormat::PackedCatalogFixture {
            tx.execute_batch(restore_handoff::INTENT_SCHEMA)?;
        }
        if format.has_restore() {
            tx.execute_batch(restore_handoff::COMPLETION_SCHEMA)?;
            if format == SidecarFormat::PreparedRestoreFixture {
                tx.execute_batch(restore_handoff::preparation::SCHEMA)?;
            }
        } else if format == SidecarFormat::PackedCatalogFixture {
            tx.execute_batch(restore_handoff::packed_seal::IMMUTABLE_INTENT)?;
        }
    }
    tx.execute("INSERT INTO enrollment VALUES (1, ?1)", [&binding])?;
    tx.commit()?;
    conn.close().map_err(|(_, err)| err)?;
    opened.control.sync_all().map_err(io_error)?;
    if opened.binding(&scope, deployment)? != binding
        || opened.native_identity()? != native_identity
    {
        return Err(CommandError::Format);
    }
    opened.native(deployment, true)?;
    Ok(scope)
}

/// Non-cloneable lock lifetime. No borrowed publisher or writer handles and
/// no restored activation.
pub struct ScopeGuard {
    opened: OpenScope,
    scope: String,
    deployment: Deployment,
    binding: Vec<u8>,
    archive: HistoryArchive,
    #[cfg(test)]
    rebound: Option<restore_handoff::Intent>,
}

/// Outcomes of a run-selected export under an enrolled scope.
#[derive(Debug, PartialEq, Eq)]
pub enum RunHistoryExport {
    Acknowledged(ObjectPin),
    NoWork,
    /// The outstanding batch contains an event outside the selected run.
    RecoverFirst,
    /// The run has too many accepted outcomes to start a bounded reservation.
    RunTooLarge,
}

impl ScopeGuard {
    /// Compare trusted configuration to durable enrollment and the active
    /// SQLite deployment under an exclusive, nonblocking destination lock.
    pub fn acquire(paths: Locators, scope: &str, deployment: &Deployment) -> Result<Self> {
        Self::acquire_format(paths, scope, deployment, SidecarFormat::Managed)
    }

    fn acquire_format(
        paths: Locators,
        scope: &str,
        deployment: &Deployment,
        format: SidecarFormat,
    ) -> Result<Self> {
        validate_scope(scope, deployment)?;
        let opened = OpenScope::open_format(paths, false, format)?;
        let binding = opened.binding(scope, deployment)?;
        opened.check_enrollment(&binding)?;
        if opened.binding(scope, deployment)? != binding {
            return Err(CommandError::Format);
        }
        opened.native(deployment, true)?;
        // Also cover reopening a committed enrollment whose final directory
        // sync was not confirmed. An invalid or absent binding still refuses.
        opened.control.sync_all().map_err(io_error)?;
        let archive =
            HistoryArchive::from_bound_directory(opened.archive.try_clone().map_err(io_error)?);
        let guard = Self {
            opened,
            scope: scope.into(),
            deployment: deployment.clone(),
            binding,
            archive,
            #[cfg(test)]
            rebound: None,
        };
        guard.verify_authority()?;
        Ok(guard)
    }

    fn verify(&self) -> Result<()> {
        if self.opened.binding(&self.scope, &self.deployment)? != self.binding {
            return Err(CommandError::Format);
        }
        Ok(())
    }

    fn open_active_native(&self, read_only: bool) -> Result<SqliteTaskStore> {
        self.verify_authority()?;
        #[cfg(test)]
        if let Some(intent) = &self.rebound {
            return intent.open_active(self, read_only);
        }
        let native = self.opened.native(&self.deployment, read_only)?;
        self.verify_authority()?;
        Ok(native)
    }

    fn verify_authority(&self) -> Result<()> {
        self.verify()?;
        #[cfg(test)]
        if self.opened.format.has_restore() {
            match &self.rebound {
                Some(intent) => intent.verify_completed(self)?,
                None => {
                    restore_handoff::require_no_intent(self)?;
                    if self.opened.format == SidecarFormat::PreparedRestoreFixture {
                        restore_handoff::preparation::require_unprepared(self)?;
                    }
                }
            }
        }
        Ok(())
    }

    /// Reserve, publish or recover, and acknowledge one exact batch in the
    /// enrolled archive. No caller-supplied batch, directory, or publisher.
    pub fn export_next(&mut self, limit: u32) -> Result<Option<ObjectPin>> {
        self.export(limit, |_| Ok(()))
    }

    /// Export one batch for the exact run. Replay a compatible reservation
    /// whole; leave any incompatible reservation to the deployment-wide path.
    pub fn export_next_for_run(&mut self, limit: u32, run: &str) -> Result<RunHistoryExport> {
        self.export_selected(limit, Some(run), |_| Ok(()))
    }

    fn export(
        &self,
        limit: u32,
        boundary: impl FnMut(ExportBoundary) -> Result<()>,
    ) -> Result<Option<ObjectPin>> {
        match self.export_selected(limit, None, boundary)? {
            RunHistoryExport::Acknowledged(pin) => Ok(Some(pin)),
            RunHistoryExport::NoWork => Ok(None),
            RunHistoryExport::RecoverFirst | RunHistoryExport::RunTooLarge => {
                Err(CommandError::Format)
            }
        }
    }

    fn export_selected(
        &self,
        limit: u32,
        run: Option<&str>,
        mut boundary: impl FnMut(ExportBoundary) -> Result<()>,
    ) -> Result<RunHistoryExport> {
        let mut store = self.open_active_native(false)?;
        let batch = match store.reserve_history_selected(limit, run)? {
            HistoryReservation::Batch(batch) => batch,
            HistoryReservation::NoWork => return Ok(RunHistoryExport::NoWork),
            HistoryReservation::RecoverFirst => return Ok(RunHistoryExport::RecoverFirst),
            HistoryReservation::RunTooLarge => return Ok(RunHistoryExport::RunTooLarge),
        };
        let durable = self
            .archive
            .publish_checked::<CommandError>(&batch, |link| {
                self.fenced_archive_link(&mut store, link, &mut boundary, |_, _| Ok(()))
            })?;
        boundary(ExportBoundary::BeforeAck)?;
        self.verify_authority()?;
        store.acknowledge_history(&durable)?;
        let pin = durable
            .batch()
            .manifest
            .clone()
            .ok_or(CommandError::Format)?;
        Ok(RunHistoryExport::Acknowledged(pin))
    }

    /// Pack a bounded set of retained ACKs as an additional immutable archive
    /// layout. Neither the outbox nor the managed serving head is changed.
    pub fn pack_history(&mut self, acks: &[ObjectPin]) -> Result<PackedHistoryReferences> {
        self.pack_history_with(acks, |_| Ok(()))
    }

    fn pack_history_with(
        &self,
        acks: &[ObjectPin],
        mut boundary: impl FnMut(ExportBoundary) -> Result<()>,
    ) -> Result<PackedHistoryReferences> {
        super::require(self.opened.format == SidecarFormat::Managed)?;
        let ordered = ordered_acks(acks)?;
        let load = |tx: &Connection, deployment: &Deployment| {
            ordered
                .iter()
                .map(|(id, ack)| {
                    let batch =
                        load_batch(tx, &deployment.namespace, id)?.ok_or(CommandError::Format)?;
                    super::require(batch.manifest.as_ref() == Some(*ack))?;
                    Ok(batch)
                })
                .collect::<Result<Vec<_>>>()
        };
        let mut store = self.open_active_native(false)?;
        let batches = store.write(|tx, deployment| load(tx, deployment))?;
        let unchanged = |tx: &Connection, deployment: &Deployment| {
            super::require(load(tx, deployment)? == batches)
        };
        let packed = self.archive.pack_enrolled(&batches, |link| {
            self.fenced_archive_link(&mut store, link, &mut boundary, unchanged)
        })?;
        store.write(|tx, deployment| {
            self.verify_authority()?;
            unchanged(tx, deployment)
        })?;
        Ok(packed)
    }

    fn fenced_archive_link(
        &self,
        store: &mut SqliteTaskStore,
        link: &dyn Fn() -> io::Result<()>,
        boundary: &mut impl FnMut(ExportBoundary) -> Result<()>,
        check: impl FnOnce(&Connection, &Deployment) -> Result<()>,
    ) -> Result<()> {
        boundary(ExportBoundary::BeforeLink)?;
        store.write(|tx, deployment| {
            self.verify_authority()?;
            check(tx, deployment)?;
            boundary(ExportBoundary::LinkFenced)?;
            link()?;
            #[cfg(test)]
            boundary(ExportBoundary::LinkInstalled)?;
            Ok(())
        })
    }
}

fn validate_scope(scope: &str, deployment: &Deployment) -> Result<()> {
    super::require(
        valid_key(&deployment.namespace)
            && valid_key(&deployment.incarnation)
            && scope.len() == 32
            && scope
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
    )
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ExportBoundary {
    BeforeLink,
    LinkFenced,
    #[cfg(test)]
    LinkInstalled,
    BeforeAck,
}

#[cfg(test)]
mod tests;
