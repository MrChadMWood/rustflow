//! Format 4 only. A preparation reserves an operation, not activation.

use super::*;

pub(in crate::native_task::history_scope) const SCHEMA: &str = "
CREATE TABLE restore_preparation (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    record BLOB NOT NULL
) STRICT;
CREATE TABLE restore_staged_seal (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1) REFERENCES restore_preparation,
    record BLOB NOT NULL
) STRICT;
CREATE TRIGGER restore_preparation_once BEFORE INSERT ON restore_preparation
WHEN EXISTS (SELECT 1 FROM restore_preparation)
BEGIN SELECT RAISE(ABORT, 'restore preparation already recorded'); END;
CREATE TRIGGER restore_preparation_no_update BEFORE UPDATE ON restore_preparation
BEGIN SELECT RAISE(ABORT, 'immutable restore preparation'); END;
CREATE TRIGGER restore_preparation_no_delete BEFORE DELETE ON restore_preparation
BEGIN SELECT RAISE(ABORT, 'immutable restore preparation'); END;
CREATE TRIGGER restore_staged_seal_once BEFORE INSERT ON restore_staged_seal
WHEN EXISTS (SELECT 1 FROM restore_staged_seal)
BEGIN SELECT RAISE(ABORT, 'restore staging already sealed'); END;
CREATE TRIGGER restore_staged_seal_no_update BEFORE UPDATE ON restore_staged_seal
BEGIN SELECT RAISE(ABORT, 'immutable restore staged seal'); END;
CREATE TRIGGER restore_staged_seal_no_delete BEFORE DELETE ON restore_staged_seal
BEGIN SELECT RAISE(ABORT, 'immutable restore staged seal'); END;";

const FORMAT: SidecarFormat = SidecarFormat::PreparedRestoreFixture;
const STORE: &str = "store";
const STAGE_PREFIX: &str = ".managed-restore-stage-";
const MAX_COPY_BYTES: u64 = 16 * 1024 * 1024;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Preparation {
    source: String,
    target: PathBuf,
    parent: Identity,
    intended: Deployment,
    head: Option<ObjectPin>,
    reservation: Option<Reservation>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Seal {
    preparation: String,
    stage: String,
    directory: Identity,
    inode: Identity,
    marker: Identity,
    digest: String,
}

fn check_format(guard: &ScopeGuard) -> Result<()> {
    require(guard.opened.format == FORMAT && guard.rebound.is_none())
}

fn fresh_hex(value: &str) -> bool {
    value.len() == 32
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn read<T: Serialize + serde::de::DeserializeOwned>(
    conn: &Connection,
    sql: &str,
) -> Result<Option<(T, String)>> {
    let value: Option<Vec<u8>> = conn.query_row(sql, [], |r| r.get(0)).optional()?;
    value
        .map(|bytes| {
            let record: T = serde_json::from_slice(&bytes).map_err(|_| CommandError::Format)?;
            require(encode(&record)? == bytes)?;
            Ok((record, blob_digest(&bytes)))
        })
        .transpose()
}

const PREPARATION: &str = "SELECT record FROM restore_preparation WHERE singleton = 1";
const SEAL: &str = "SELECT record FROM restore_staged_seal WHERE singleton = 1";

pub(in crate::native_task::history_scope) fn require_unprepared(guard: &ScopeGuard) -> Result<()> {
    check_format(guard)?;
    let conn = guard.opened.sidecar(OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    guard.opened.verify_enrollment(&conn, &guard.binding)?;
    require(
        read::<Preparation>(&conn, PREPARATION)?.is_none() && read::<Seal>(&conn, SEAL)?.is_none(),
    )
}

fn reservation(guard: &ScopeGuard, source: &SqliteTaskStore) -> Result<Option<Reservation>> {
    pending(source)?
        .as_ref()
        .map(|batch| Reservation::capture(&guard.archive, batch))
        .transpose()
}

pub(super) fn no_journals(dir: &File, name: &str) -> Result<()> {
    for suffix in ["-wal", "-shm", "-journal"] {
        require(absent(dir, &format!("{name}{suffix}"))?)?;
    }
    Ok(())
}

fn vacant_target(guard: &ScopeGuard, target: &Path) -> Result<()> {
    let (_, name) = target_entry(guard, target)?;
    let dir = &guard.opened.native_parent;
    require(absent(dir, name)? && absent(dir, &native_marker(target)?)?)?;
    no_journals(dir, name)
}

pub(in crate::native_task::history_scope) fn begin(
    guard: &ScopeGuard,
    target: &Path,
) -> Result<()> {
    check_format(guard)?;
    require_no_intent(guard)?;
    require_unprepared(guard)?;
    vacant_target(guard, target)?;
    let source = guard.open_active_native(true)?;
    let prep = Preparation {
        source: blob_digest(&guard.binding),
        target: target.into(),
        parent: target_entry(guard, target)?.0,
        intended: Deployment {
            namespace: guard.deployment.namespace.clone(),
            incarnation: fresh_incarnation(&source.conn)?,
        },
        head: guard.check_restore_catalog(&source, &source)?,
        reservation: reservation(guard, &source)?,
    };
    require_unrecorded(&source.conn, &prep.intended.incarnation)?;
    write_record(
        guard,
        "INSERT INTO restore_preparation VALUES (1, ?1)",
        encode(&prep)?,
    )
}

pub(in crate::native_task::history_scope) fn reopen_source(
    paths: Locators,
    scope: &str,
    old: &Deployment,
) -> Result<ScopeGuard> {
    reopen_source_format(paths, scope, old, FORMAT)
}

fn facts(guard: &ScopeGuard, target: &Path) -> Result<(Preparation, String, Option<Seal>)> {
    guard.verify()?;
    let conn = guard.opened.sidecar(OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let tx = conn.unchecked_transaction()?;
    guard.opened.verify_enrollment(&tx, &guard.binding)?;
    let (prep, digest) = read::<Preparation>(&tx, PREPARATION)?.ok_or(CommandError::Format)?;
    require(
        prep.source == blob_digest(&guard.binding)
            && prep.target == target
            && prep.parent == target_entry(guard, target)?.0
            && prep.intended.namespace == guard.deployment.namespace
            && fresh_hex(&prep.intended.incarnation),
    )?;
    let seal = read::<Seal>(&tx, SEAL)?.map(|(seal, _)| seal);
    if let Some(seal) = &seal {
        require(seal.preparation == digest)?;
    }
    Ok((prep, digest, seal))
}

fn check_source(guard: &ScopeGuard, prep: &Preparation, source: &SqliteTaskStore) -> Result<()> {
    require(source.deployment() == &guard.deployment)?;
    require_unrecorded(&source.conn, &prep.intended.incarnation)?;
    require(
        guard.check_restore_catalog(source, source)? == prep.head
            && reservation(guard, source)? == prep.reservation,
    )
}

fn stat(dir: &File, name: &str, links: u8) -> Result<Identity> {
    Ok(regular_links(
        fs::statat(dir, name, AtFlags::SYMLINK_NOFOLLOW).map_err(io_error)?,
        links,
    )?
    .into())
}

fn digest_closed(dir: &File, links: u8, expected: &Identity) -> Result<String> {
    digest_closed_target(dir, STORE, links, expected, true)
}

pub(super) fn digest_closed_target(
    dir: &File,
    name: &str,
    links: u8,
    expected: &Identity,
    sync: bool,
) -> Result<String> {
    no_journals(dir, name)?;
    // No SQLite connection to the staged/final inode may be live here.
    let file: File = fs::openat(dir, name, FILE_FLAGS | OFlags::RDONLY, Mode::empty())
        .map_err(io_error)?
        .into();
    require(
        Identity::from(regular_links(fs::fstat(&file).map_err(io_error)?, links)?) == *expected,
    )?;
    let mut bytes = Vec::new();
    (&file).take(MAX_COPY_BYTES + 1).read_to_end(&mut bytes)?;
    require(bytes.len() as u64 <= MAX_COPY_BYTES && stat(dir, name, links)? == *expected)?;
    no_journals(dir, name)?;
    if sync {
        file.sync_all()?;
    }
    Ok(blob_digest(&bytes))
}

/// Packed custody only reads closed, quiescent copies. A standard SQLite
/// read-only WAL open can create WAL/SHM entries and spoil that boundary.
pub(in crate::native_task::history_scope) fn open_closed_target(path: &Path) -> Result<Connection> {
    use std::fmt::Write as _;

    require(exact_locator(path))?;
    let parent = open_directory(path.parent().ok_or(CommandError::Format)?)?;
    let name = path
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or(CommandError::Format)?;
    entry(&parent, name)?;
    no_journals(&parent, name)?;
    let mut uri = String::from("file:");
    for byte in path.as_os_str().as_bytes() {
        if byte.is_ascii_alphanumeric() || b"/-_.~".contains(byte) {
            uri.push(char::from(*byte));
        } else {
            write!(&mut uri, "%{byte:02X}").map_err(|_| CommandError::Format)?;
        }
    }
    uri.push_str("?immutable=1");
    let conn = Connection::open_with_flags(
        uri,
        OpenFlags::SQLITE_OPEN_READ_ONLY
            | OpenFlags::SQLITE_OPEN_URI
            | OpenFlags::SQLITE_OPEN_NOFOLLOW,
    )?;
    let app: i32 = conn.pragma_query_value(None, "application_id", |row| row.get(0))?;
    let version: i32 = conn.pragma_query_value(None, "user_version", |row| row.get(0))?;
    use crate::native_task::{APPLICATION_ID, NativeSchema};
    require((app, version) == (APPLICATION_ID, NativeSchema::Configured.version()?))?;
    Ok(conn)
}

fn stage(
    guard: &ScopeGuard,
    prep: &Preparation,
    preparation: String,
    source: &SqliteTaskStore,
) -> Result<Seal> {
    let parent = &guard.opened.native_parent;
    let stage = format!("{STAGE_PREFIX}{}", fresh_incarnation(&source.conn)?);
    fs::mkdirat(parent, &stage, Mode::from_bits_truncate(0o700)).map_err(io_error)?;
    let stage_path = prep.target.with_file_name(&stage);
    let dir = open_directory(&stage_path)?;
    let directory = dir_stat(&dir)?.into();
    let name = native_marker(&prep.target)?;
    let path = stage_path.join(STORE);
    let copy = SqliteTaskStore::restore_inactive(&guard.opened.paths.native, &path)?;
    let inode = stat(&dir, STORE, 1)?;
    require(!active(&copy)? && copy.deployment() == source.deployment())?;
    let (head, _) = check_references(guard, source, &copy)?;
    require(head == prep.head && reservation(guard, &copy)? == prep.reservation)?;
    require_unrecorded(&copy.conn, &prep.intended.incarnation)?;
    copy.conn.close().map_err(|(_, err)| err)?;
    let digest = digest_closed(&dir, 1, &inode)?;
    write_marker(&dir, &name, &guard.scope)?;
    let marker = read_marker(&dir, &name, &guard.scope)?;
    parent.sync_all()?;
    let seal = Seal {
        preparation,
        stage,
        directory,
        inode,
        marker,
        digest,
    };
    write_record(
        guard,
        "INSERT INTO restore_staged_seal VALUES (1, ?1)",
        encode(&seal)?,
    )?;
    Ok(seal)
}

impl Seal {
    fn directory(&self, target: &Path) -> Result<File> {
        require(self.stage.strip_prefix(STAGE_PREFIX).is_some_and(fresh_hex))?;
        let dir = open_directory(&target.with_file_name(&self.stage))?;
        let stat = dir_stat(&dir)?;
        require(stat.st_mode & 0o077 == 0 && Identity::from(stat) == self.directory)?;
        Ok(dir)
    }

    fn links(&self, guard: &ScopeGuard, target: &Path, dir: &File) -> Result<(bool, bool)> {
        let (_, name) = target_entry(guard, target)?;
        let marker = native_marker(target)?;
        let parent = &guard.opened.native_parent;
        let linked = !absent(parent, name)?;
        let marked = !absent(parent, &marker)?;
        let db_links = if linked { 2 } else { 1 };
        let marker_links = if marked { 2 } else { 1 };
        require(
            stat(dir, STORE, db_links)? == self.inode
                && (!linked || stat(parent, name, db_links)? == self.inode)
                && read_marker_links(dir, &marker, &guard.scope, marker_links)? == self.marker
                && (!marked
                    || read_marker_links(parent, &marker, &guard.scope, marker_links)?
                        == self.marker),
        )?;
        Ok((linked, marked))
    }
}

impl Preparation {
    fn into_intent(self, seal: Seal) -> Intent {
        Intent {
            source: self.source,
            target: self.target,
            parent: self.parent,
            inode: seal.inode,
            marker: seal.marker,
            intended: self.intended,
            head: self.head,
            reservation: self.reservation,
        }
    }
}

pub(super) fn verify_linked(guard: &ScopeGuard, intent: &Intent) -> Result<()> {
    let (prep, _, seal) = facts(guard, &intent.target)?;
    let seal = seal.ok_or(CommandError::Format)?;
    let dir = seal.directory(&intent.target)?;
    require(seal.links(guard, &intent.target, &dir)? == (true, true))?;
    // After intent, native activation may change the file. The durable
    // intent must still be the exact join of the two immutable records.
    require(encode(&prep.into_intent(seal))? == encode(intent)?)
}

pub(in crate::native_task::history_scope) fn resume<'a>(
    guard: &'a ScopeGuard,
    target: &Path,
    before_intent: impl FnOnce(),
) -> Result<Handoff<'a>> {
    check_format(guard)?;
    if records(guard)?.0.is_some() {
        return Handoff::reopen(guard, target);
    }
    let (prep, digest, seal) = facts(guard, target)?;
    let mut source = SqliteTaskStore::open(&guard.opened.paths.native)?;
    check_source(guard, &prep, &source)?;
    if seal.is_none() {
        // Never adopt unsealed staging entries. A new stage is permitted
        // only while every final path is still vacant.
        vacant_target(guard, target)?;
        if active(&source)? {
            source.deactivate()?;
        }
    }
    require(!active(&source)?)?;
    restore::validate_history(&source.conn)?;
    check_source(guard, &prep, &source)?;
    let seal = match seal {
        Some(seal) => seal,
        None => stage(guard, &prep, digest, &source)?,
    };
    let parent = &guard.opened.native_parent;
    let (_, name) = target_entry(guard, target)?;
    let marker = native_marker(target)?;
    let dir = seal.directory(target)?;
    no_journals(parent, name)?;
    let (linked, marked) = seal.links(guard, target, &dir)?;
    require(digest_closed(&dir, if linked { 2 } else { 1 }, &seal.inode)? == seal.digest)?;
    if !marked {
        fs::linkat(&dir, &marker, parent, &marker, AtFlags::empty()).map_err(io_error)?;
    }
    if !linked {
        fs::linkat(&dir, STORE, parent, name, AtFlags::empty()).map_err(io_error)?;
    }
    parent.sync_all()?;
    before_intent();
    no_journals(parent, name)?;
    require(seal.links(guard, target, &dir)? == (true, true))?;
    require(digest_closed(&dir, 2, &seal.inode)? == seal.digest)?;
    check_source(guard, &prep, &source)?;
    Handoff::append(guard, prep.into_intent(seal))
}

/// Pure selection under the original destination lock. No recovery API is
/// called, even when an exact inactive or already-activated target exists.
fn open_current(
    paths: Locators,
    scope: &str,
    old: &Deployment,
    target: &Path,
    replay: Option<&CatalogRequest>,
) -> Result<(ScopeGuard, Option<PublishedRoot>)> {
    let mut guard = reopen_enrollment(paths, scope, old, FORMAT, false)?;
    guard.rebound = Some(completed_intent(&guard, target)?);
    let native = guard.open_active_native(true)?;
    let head = guard.read_selected_head(&native, replay)?;
    Ok((guard, head))
}

/// New writes use the normal managed publisher. An exact replay request
/// may reopen a registered candidate whose rename preceded catalog completion.
pub(in crate::native_task::history_scope) fn acquire_current(
    paths: Locators,
    scope: &str,
    old: &Deployment,
    target: &Path,
    replay: Option<&CatalogRequest>,
) -> Result<ScopeGuard> {
    open_current(paths, scope, old, target, replay).map(|(guard, _)| guard)
}

/// Fresh passive reader; never opens either database read-write or returns
/// a publication guard. Previously pinned roots do not need this selection.
pub(in crate::native_task::history_scope) fn read_current(
    paths: Locators,
    scope: &str,
    old: &Deployment,
    target: &Path,
) -> Result<Option<PublishedRoot>> {
    open_current(paths, scope, old, target, None).map(|(_, head)| head)
}
