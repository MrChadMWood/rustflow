//! Offline owner-private composition. The two fixture records are not a
//! sidecar format proposal and cannot make a restored scope operational.

use super::*;
use crate::native_task::{
    outbox::load_batch,
    require,
    restore::{self, fresh_incarnation, require_unrecorded},
};
use flow_model::{native_history::OutcomeBatch, native_task::TaskCommands};
use serde::Deserialize;

const INTENT: &str = "fixture-restore-intent";
const COMPLETE: &str = "fixture-restore-complete";
const MAX_RECORD: u64 = 8192;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Intent {
    // The bound enrollment contains the source locator, inode, deployment,
    // and all directory, marker, lock and sidecar identities.
    source: String,
    target: PathBuf,
    parent: Identity,
    inode: Identity,
    intended: Deployment,
}

/// Nonconstructible outside this module, borrowed from the held scope lock.
pub(in crate::native_task) struct Handoff<'a> {
    guard: &'a ScopeGuard,
    intent: Intent,
    bytes: Vec<u8>,
}

/// Reopen for *restore only*. Never grant an active scope on this basis.
pub(super) fn reopen_source(paths: Locators, scope: &str, old: &Deployment) -> Result<ScopeGuard> {
    let opened = OpenScope::open(paths, false)?;
    let binding = opened.binding(scope, old)?;
    opened.check_enrollment(&binding)?;
    let archive = HistoryArchive::from_bound_directory(opened.archive.try_clone()?);
    let guard = ScopeGuard {
        opened,
        scope: scope.into(),
        deployment: old.clone(),
        binding,
        archive,
    };
    guard.verify()?;
    let source = SqliteTaskStore::open_read_only(&guard.opened.paths.native)?;
    require(source.deployment() == old && !active(&source)?)?;
    guard.verify()?;
    Ok(guard)
}

impl<'a> Handoff<'a> {
    pub(super) fn begin(guard: &'a ScopeGuard, target: &Path) -> Result<Self> {
        let control = &guard.opened.control;
        require(absent(control, INTENT)? && absent(control, COMPLETE)?)?;
        let Prepared {
            source,
            copy,
            parent,
            inode,
            ..
        } = prepare(guard, target)?;
        let intent = Intent {
            source: blob_digest(&guard.binding),
            target: target.into(),
            parent,
            inode,
            intended: Deployment {
                namespace: source.deployment().namespace.clone(),
                incarnation: fresh_incarnation(&copy.conn)?,
            },
        };
        require_unrecorded(&source.conn, &intent.intended.incarnation)?;
        require_unrecorded(&copy.conn, &intent.intended.incarnation)?;
        let bytes = serde_json::to_vec(&intent).map_err(|_| CommandError::Format)?;
        let handoff = Self {
            guard,
            intent,
            bytes,
        };
        handoff.verify_files()?;
        write_record(control, INTENT, &handoff.bytes)?;
        handoff.verify()?;
        Ok(handoff)
    }

    pub(super) fn reopen(guard: &'a ScopeGuard, target: &Path) -> Result<Self> {
        let bytes = read_record(&guard.opened.control, INTENT)?.ok_or(CommandError::Format)?;
        let intent: Intent = serde_json::from_slice(&bytes).map_err(|_| CommandError::Format)?;
        require(intent.target == target && exact_locator(target))?;
        let handoff = Self {
            guard,
            intent,
            bytes,
        };
        handoff.verify()?;
        Ok(handoff)
    }

    pub(in crate::native_task) fn incarnation(&self) -> &str {
        &self.intent.intended.incarnation
    }

    fn state(&self) -> Result<(SqliteTaskStore, bool)> {
        self.verify()?;
        let target = SqliteTaskStore::open_read_only(&self.intent.target)?;
        let active = active(&target)?;
        let expected = if active {
            &self.intent.intended
        } else {
            &self.guard.deployment
        };
        require(target.deployment() == expected)?;
        let source = self.source()?;
        check_references(self.guard, &source, &target)?;
        self.verify_files()?;
        Ok((target, active))
    }

    pub(in crate::native_task) fn open_inactive_target(&self) -> Result<SqliteTaskStore> {
        require(!self.completed()?)?;
        let (_, active) = self.state()?;
        require(!active)?;
        let target = SqliteTaskStore::open(&self.intent.target)?;
        require(target.deployment() == &self.guard.deployment)?;
        self.verify()?;
        // The native IMMEDIATE transaction rechecks inactive authority and
        // absence from the target's history before making any mutation.
        Ok(target)
    }

    pub(in crate::native_task) fn verify(&self) -> Result<()> {
        self.verify_files()?;
        require(read_record(&self.guard.opened.control, INTENT)?.as_ref() == Some(&self.bytes))?;
        let source = self.source()?;
        require_unrecorded(&source.conn, self.incarnation())?;
        self.verify_files()
    }

    fn source(&self) -> Result<SqliteTaskStore> {
        let store = SqliteTaskStore::open_read_only(&self.guard.opened.paths.native)?;
        require(store.deployment() == &self.guard.deployment && !active(&store)?)?;
        Ok(store)
    }

    fn verify_files(&self) -> Result<()> {
        self.guard.verify()?;
        let (parent, name) = target_entry(self.guard, &self.intent.target)?;
        require(
            self.intent.source == blob_digest(&self.guard.binding)
                && self.intent.parent == parent
                && self.intent.inode == entry(&self.guard.opened.native_parent, name)?.into()
                && self.intent.intended.namespace == self.guard.deployment.namespace
                && self.incarnation().len() == 32
                && self
                    .incarnation()
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
        )
    }

    fn completed(&self) -> Result<bool> {
        let retained = read_record(&self.guard.opened.control, COMPLETE)?;
        require(retained.as_ref().is_none_or(|bytes| bytes == &self.bytes))?;
        Ok(retained.is_some())
    }

    pub(super) fn settle(&self) -> Result<Deployment> {
        let (_, active) = self.state()?;
        let complete = self.completed()?;
        if !active {
            require(!complete)?;
            restore::activate_scoped(self)?;
        }
        let (target, active) = self.state()?;
        require(active)?;
        // Do not settle a row claiming the pin without the retained native
        // history entry. Recheck history before recording the outcome.
        restore::validate_history(&target.conn)?;
        self.verify()?;
        if !complete {
            write_record(&self.guard.opened.control, COMPLETE, &self.bytes)?;
        }
        Ok(self.intent.intended.clone())
    }
}

fn read_record(dir: &File, name: &str) -> Result<Option<Vec<u8>>> {
    let mut file = match fs::openat(dir, name, FILE_FLAGS | OFlags::RDONLY, Mode::empty()) {
        Ok(fd) => File::from(fd),
        Err(Errno::NOENT) if absent(dir, name)? => return Ok(None),
        Err(err) => return Err(io_error(err)),
    };
    let stat = regular(fs::fstat(&file).map_err(io_error)?)?;
    require(stat.st_mode & 0o077 == 0)?;
    let mut bytes = Vec::new();
    (&mut file).take(MAX_RECORD + 1).read_to_end(&mut bytes)?;
    require(
        (1..=MAX_RECORD).contains(&(bytes.len() as u64)) && bytes.len() as i64 == stat.st_size,
    )?;
    require(Identity::from(stat) == entry(dir, name)?.into())?;
    // Also handle a process exiting after writing the record but before
    // receiving its sync result. A torn record is never repaired/adopted.
    file.sync_all()?;
    dir.sync_all()?;
    Ok(Some(bytes))
}

fn write_record(dir: &File, name: &str, bytes: &[u8]) -> Result<()> {
    require((1..=MAX_RECORD).contains(&(bytes.len() as u64)))?;
    let mut file = create_file(dir, name).map_err(io_error)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    dir.sync_all()?;
    Ok(())
}

pub(super) fn active(store: &SqliteTaskStore) -> Result<bool> {
    Ok(store.conn.query_row(
        "SELECT active FROM deployment WHERE singleton = 1",
        [],
        |r| r.get(0),
    )?)
}

pub(super) fn pending(store: &SqliteTaskStore) -> Result<Option<OutcomeBatch>> {
    let tx = store.conn.unchecked_transaction()?;
    let mut statement =
        tx.prepare("SELECT id FROM history_batch WHERE manifest_hash IS NULL LIMIT 2")?;
    let ids = statement
        .query_map([], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    require(ids.len() <= 1)?;
    ids.first()
        .map(|id| load_batch(&tx, &store.deployment().namespace, id)?.ok_or(CommandError::Format))
        .transpose()
}

fn check_references(
    guard: &ScopeGuard,
    source: &SqliteTaskStore,
    target: &SqliteTaskStore,
) -> Result<Option<OutcomeBatch>> {
    guard.check_restore_catalog(source, target)?;
    let batch = pending(source)?;
    require(pending(target)? == batch)?;
    if let Some(batch) = &batch {
        guard.archive.read_batch_references(batch)?;
    }
    Ok(batch)
}

fn target_entry<'a>(guard: &ScopeGuard, target: &'a Path) -> Result<(Identity, &'a str)> {
    let dir = &guard.opened.native_parent;
    let stat = dir_stat(dir)?;
    require(
        exact_locator(target)
            && target.parent() == guard.opened.paths.native.parent()
            && stat.st_mode & 0o077 == 0
            && absent(dir, &native_marker(target)?)?,
    )?;
    Ok((
        stat.into(),
        target
            .file_name()
            .and_then(|n| n.to_str())
            .ok_or(CommandError::Format)?,
    ))
}

pub(super) struct Prepared {
    pub(super) source: SqliteTaskStore,
    pub(super) copy: SqliteTaskStore,
    pub(super) batch: Option<OutcomeBatch>,
    parent: Identity,
    inode: Identity,
}

pub(super) fn prepare(guard: &ScopeGuard, target: &Path) -> Result<Prepared> {
    let (parent, name) = target_entry(guard, target)?;
    let dir = &guard.opened.native_parent;
    require(absent(dir, name)?)?;
    for suffix in ["-wal", "-shm", "-journal"] {
        require(absent(dir, &format!("{name}{suffix}"))?)?;
    }
    let mut source = guard.open_active_native(false)?;
    guard.check_restore_catalog(&source, &source)?;
    source.deactivate()?;
    let copy = SqliteTaskStore::restore_inactive(&guard.opened.paths.native, target)?;
    let inode = Identity::from(entry(dir, name)?);
    require(!active(&source)? && !active(&copy)? && copy.deployment() == source.deployment())?;
    let batch = check_references(guard, &source, &copy)?;
    require(inode == entry(dir, name)?.into())?;
    Ok(Prepared {
        source,
        copy,
        batch,
        parent,
        inode,
    })
}
