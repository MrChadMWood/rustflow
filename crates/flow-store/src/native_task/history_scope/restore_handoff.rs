//! Isolated format-3/4 candidates: one same-host archive-scope handoff.

use super::*;
use crate::{
    native_history::BatchArchiveReferences,
    native_task::{
        TransactionBehavior,
        outbox::load_batch,
        require,
        restore::{self, fresh_incarnation, require_unrecorded},
    },
};
use flow_model::{native_history::OutcomeBatch, native_task::TaskCommands};
use rusqlite::{OptionalExtension, params};
use serde::Deserialize;

pub(super) mod packed_seal;
pub(super) mod preparation;

pub(super) const INTENT_SCHEMA: &str = "
CREATE TABLE restore_intent (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    intent BLOB NOT NULL
) STRICT;";

pub(super) const COMPLETION_SCHEMA: &str = "
CREATE TABLE restore_completion (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1) REFERENCES restore_intent,
    intent_digest TEXT NOT NULL
) STRICT;";

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Intent {
    // The bound enrollment contains the source locator, inode, deployment,
    // and all directory, marker, lock and sidecar identities.
    source: String,
    target: PathBuf,
    parent: Identity,
    inode: Identity,
    marker: Identity,
    intended: Deployment,
    pub(super) head: Option<ObjectPin>,
    reservation: Option<Reservation>,
}

#[derive(PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Reservation {
    id: String,
    members: String,
    visible: Option<(ObjectPin, ObjectPin)>,
}

impl Reservation {
    pub(super) fn members(batch: &OutcomeBatch) -> Result<String> {
        // The native batch ID pins source and event IDs, not the exact rows.
        let exact = batch
            .events
            .iter()
            .map(|e| {
                (
                    &e.event_id,
                    &e.invocation,
                    e.epoch,
                    e.succeeded,
                    &e.outcome_digest,
                )
            })
            .collect::<Vec<_>>();
        Ok(blob_digest(&encode(&(
            &batch.source,
            &batch.batch_id,
            exact,
        ))?))
    }

    fn capture(archive: &HistoryArchive, batch: &OutcomeBatch) -> Result<Self> {
        Ok(Self {
            id: batch.batch_id.clone(),
            members: Self::members(batch)?,
            visible: archive
                .read_batch_references(batch)?
                .map(|BatchArchiveReferences { manifest, parquet }| (manifest, parquet)),
        })
    }
}

/// Nonconstructible outside this module, borrowed from the held scope lock.
pub(in crate::native_task) struct Handoff<'a> {
    guard: &'a ScopeGuard,
    intent: Intent,
    bytes: Vec<u8>,
}

/// Reopen for *restore only*. Never grant an active scope on this basis.
pub(super) fn reopen_source(paths: Locators, scope: &str, old: &Deployment) -> Result<ScopeGuard> {
    reopen_source_format(paths, scope, old, SidecarFormat::RestoreFixture)
}

fn reopen_source_format(
    paths: Locators,
    scope: &str,
    old: &Deployment,
    format: SidecarFormat,
) -> Result<ScopeGuard> {
    let guard = reopen_enrollment(paths, scope, old, format, true)?;
    let source = SqliteTaskStore::open_read_only(&guard.opened.paths.native)?;
    require(
        source.deployment() == old
            && (format == SidecarFormat::PreparedRestoreFixture || !active(&source)?),
    )?;
    // Recover the directory ACK for a committed sidecar append before
    // reading it as authority. Passive readers don't call this constructor.
    guard.opened.control.sync_all()?;
    guard.verify()?;
    Ok(guard)
}

fn reopen_enrollment(
    paths: Locators,
    scope: &str,
    old: &Deployment,
    format: SidecarFormat,
    recover: bool,
) -> Result<ScopeGuard> {
    validate_scope(scope, old)?;
    let opened = OpenScope::open_format(paths, false, format)?;
    let binding = opened.binding(scope, old)?;
    if recover {
        opened.check_enrollment(&binding)?;
    } else {
        let conn = opened.sidecar(OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        opened.verify_enrollment(&conn, &binding)?;
    }
    let archive = HistoryArchive::from_bound_directory(opened.archive.try_clone()?);
    let guard = ScopeGuard {
        opened,
        scope: scope.into(),
        deployment: old.clone(),
        binding,
        archive,
        rebound: None,
    };
    guard.verify()?;
    Ok(guard)
}

// Unlike Handoff::reopen, a selection can't be used to settle or activate.
fn completed_intent(guard: &ScopeGuard, target: &Path) -> Result<Intent> {
    let (bytes, complete) = records(guard)?;
    require(complete.is_some())?;
    decode_intent(&bytes.ok_or(CommandError::Format)?, target)
}

fn decode_intent(bytes: &[u8], target: &Path) -> Result<Intent> {
    let intent: Intent = serde_json::from_slice(bytes).map_err(|_| CommandError::Format)?;
    require(intent.target == target && encode(&intent)? == bytes && exact_locator(target))?;
    Ok(intent)
}

impl ScopeGuard {
    /// Restart the single handoff using original enrollment and an exact
    /// trusted target locator. An inactive target may activate only against a
    /// durable intent. A completed handoff only reopens, never activates.
    pub(super) fn rebind(
        paths: Locators,
        scope: &str,
        old: &Deployment,
        target: &Path,
    ) -> Result<Self> {
        let mut guard = reopen_source(paths, scope, old)?;
        let handoff = Handoff::reopen(&guard, target)?;
        guard.rebound = Some(handoff.settled_intent()?);
        guard.open_active_native(true)?;
        Ok(guard)
    }
}

impl<'a> Handoff<'a> {
    pub(super) fn begin(guard: &'a ScopeGuard, target: &Path) -> Result<Self> {
        require_no_intent(guard)?;
        let Prepared {
            source,
            copy,
            parent,
            inode,
            head,
            batch,
        } = prepare(guard, target)?;
        let name = native_marker(target)?;
        write_marker(&guard.opened.native_parent, &name, &guard.scope)?;
        let intent = Intent {
            source: blob_digest(&guard.binding),
            target: target.into(),
            parent,
            inode,
            marker: read_marker(&guard.opened.native_parent, &name, &guard.scope)?,
            intended: Deployment {
                namespace: source.deployment().namespace.clone(),
                incarnation: fresh_incarnation(&copy.conn)?,
            },
            head,
            reservation: batch
                .as_ref()
                .map(|b| Reservation::capture(&guard.archive, b))
                .transpose()?,
        };
        require_unrecorded(&source.conn, &intent.intended.incarnation)?;
        require_unrecorded(&copy.conn, &intent.intended.incarnation)?;
        Self::append(guard, intent)
    }

    fn append(guard: &'a ScopeGuard, intent: Intent) -> Result<Self> {
        let bytes = encode(&intent)?;
        let handoff = Self {
            guard,
            intent,
            bytes,
        };
        handoff.intent.verify_files(guard)?;
        write_record(
            guard,
            "INSERT INTO restore_intent VALUES (1, ?1)",
            &handoff.bytes,
        )?;
        handoff.verify()?;
        Ok(handoff)
    }

    pub(super) fn reopen(guard: &'a ScopeGuard, target: &Path) -> Result<Self> {
        let (intent, _) = records(guard)?;
        let bytes = intent.ok_or(CommandError::Format)?;
        let intent = decode_intent(&bytes, target)?;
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
        let source = self.intent.source(self.guard)?;
        let (head, batch) = check_references(self.guard, &source, &target)?;
        let reservation = batch
            .as_ref()
            .map(|b| Reservation::capture(&self.guard.archive, b))
            .transpose()?;
        require(head == self.intent.head && reservation == self.intent.reservation)?;
        self.intent.verify_files(self.guard)?;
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
        self.intent.verify_files(self.guard)?;
        require(records(self.guard)?.0.as_ref() == Some(&self.bytes))?;
        let source = self.intent.source(self.guard)?;
        require_unrecorded(&source.conn, self.incarnation())?;
        self.intent.verify_files(self.guard)
    }

    pub(in crate::native_task) fn activation_pin(&self, tx: &Connection) -> Result<String> {
        let source = self.intent.source(self.guard)?;
        require(self.guard.check_restore_catalog_in(&source, tx)? == self.intent.head)?;
        let batch = pending_in(tx, &self.intent.intended.namespace)?;
        match (batch, &self.intent.reservation) {
            (None, None) => (),
            (Some(batch), Some(reserved)) => {
                require(Reservation::capture(&self.guard.archive, &batch)? == *reserved)?
            }
            _ => return Err(CommandError::Format),
        }
        Ok(self.incarnation().into())
    }

    fn completed(&self) -> Result<bool> {
        let (intent, complete) = records(self.guard)?;
        require(intent.as_ref() == Some(&self.bytes))?;
        Ok(complete.is_some())
    }

    pub(super) fn settle(&self) -> Result<Deployment> {
        if self.completed()? {
            self.intent.open_active(self.guard, true)?;
            return Ok(self.intent.intended.clone());
        }
        let (_, active) = self.state()?;
        if !active {
            restore::activate_scoped(self)?;
        }
        let (target, active) = self.state()?;
        require(active)?;
        // Do not settle a row claiming the pin without the retained native
        // history entry. Recheck history before recording the outcome.
        restore::validate_history(&target.conn)?;
        self.verify()?;
        write_record(
            self.guard,
            "INSERT INTO restore_completion VALUES (1, ?1)",
            blob_digest(&self.bytes),
        )?;
        Ok(self.intent.intended.clone())
    }

    fn settled_intent(self) -> Result<Intent> {
        self.settle()?;
        Ok(self.intent)
    }
}

impl Intent {
    fn source(&self, guard: &ScopeGuard) -> Result<SqliteTaskStore> {
        let store = SqliteTaskStore::open_read_only(&guard.opened.paths.native)?;
        require(store.deployment() == &guard.deployment && !active(&store)?)?;
        Ok(store)
    }

    fn verify_files(&self, guard: &ScopeGuard) -> Result<()> {
        guard.verify()?;
        let (parent, name) = target_entry(guard, &self.target)?;
        let dir = &guard.opened.native_parent;
        let incarnation = &self.intended.incarnation;
        require(
            self.source == blob_digest(&guard.binding)
                && self.parent == parent
                && self.intended.namespace == guard.deployment.namespace
                && incarnation.len() == 32
                && incarnation
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
        )?;
        if guard.opened.format == SidecarFormat::PreparedRestoreFixture {
            preparation::verify_linked(guard, self)
        } else {
            require(
                self.inode == entry(dir, name)?.into()
                    && self.marker
                        == read_marker(dir, &native_marker(&self.target)?, &guard.scope)?,
            )
        }
    }

    pub(super) fn verify_completed(&self, guard: &ScopeGuard) -> Result<()> {
        self.verify_files(guard)?;
        let (intent, complete) = records(guard)?;
        require(complete.is_some() && intent == Some(encode(self)?))?;
        let source = self.source(guard)?;
        require_unrecorded(&source.conn, &self.intended.incarnation)?;
        self.verify_files(guard)
    }

    pub(super) fn open_active(
        &self,
        guard: &ScopeGuard,
        read_only: bool,
    ) -> Result<SqliteTaskStore> {
        self.verify_completed(guard)?;
        let store = if read_only {
            SqliteTaskStore::open_read_only(&self.target)?
        } else {
            SqliteTaskStore::open(&self.target)?
        };
        super::super::require_active(&store.conn, &self.intended)?;
        require(store.deployment() == &self.intended)?;
        if guard.opened.format == SidecarFormat::PreparedRestoreFixture {
            // Activation and settlement already validated the restored
            // history. Reopen checks the two exact history keys, not a
            // database-wide restore preflight or a search for authority.
            let recorded = store.conn.query_row(
                "SELECT EXISTS (
                    SELECT 1 FROM deployment_history AS prior
                    CROSS JOIN deployment_history AS replacement
                    CROSS JOIN write_generation AS g
                    WHERE prior.incarnation = ?1 AND replacement.incarnation = ?2
                    AND g.singleton = 1 AND replacement.sequence > prior.sequence
                    AND replacement.generation_floor BETWEEN prior.generation_floor AND g.highwater
                )",
                params![guard.deployment.incarnation, self.intended.incarnation],
                |row| row.get(0),
            )?;
            require(recorded)?;
        } else {
            restore::validate_history(&store.conn)?;
        }
        if let Some(reserved) = &self.reservation {
            let batch = store
                .history_batch(&reserved.id)?
                .ok_or(CommandError::Format)?;
            let actual = Reservation::capture(&guard.archive, &batch)?;
            require(
                actual.members == reserved.members
                    && reserved
                        .visible
                        .as_ref()
                        .is_none_or(|pins| actual.visible.as_ref() == Some(pins)),
            )?;
        }
        self.verify_files(guard)?;
        Ok(store)
    }
}

pub(super) fn encode(value: &impl Serialize) -> Result<Vec<u8>> {
    serde_json::to_vec(value).map_err(|_| CommandError::Format)
}

type Records = (Option<Vec<u8>>, Option<String>);

fn records(guard: &ScopeGuard) -> Result<Records> {
    require(guard.opened.format.has_restore())?;
    let conn = guard.opened.sidecar(OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let conn = conn.unchecked_transaction()?;
    guard.opened.verify_enrollment(&conn, &guard.binding)?;
    let intent: Option<Vec<u8>> = conn
        .query_row(
            "SELECT intent FROM restore_intent WHERE singleton = 1",
            [],
            |r| r.get(0),
        )
        .optional()?;
    let complete: Option<String> = conn
        .query_row(
            "SELECT intent_digest FROM restore_completion WHERE singleton = 1",
            [],
            |r| r.get(0),
        )
        .optional()?;
    if let Some(digest) = &complete {
        require(
            intent
                .as_ref()
                .is_some_and(|bytes| &blob_digest(bytes) == digest),
        )?;
    }
    Ok((intent, complete))
}

pub(super) fn require_no_intent(guard: &ScopeGuard) -> Result<()> {
    require(records(guard)? == (None, None))
}

fn write_record(guard: &ScopeGuard, sql: &str, value: impl rusqlite::ToSql) -> Result<()> {
    require(guard.opened.format.has_restore())?;
    write_owner_record(guard, sql, value)
}

fn write_owner_record(guard: &ScopeGuard, sql: &str, value: impl rusqlite::ToSql) -> Result<()> {
    guard.verify()?;
    let mut conn = guard.opened.sidecar(OpenFlags::SQLITE_OPEN_READ_WRITE)?;
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    guard.opened.verify_enrollment(&tx, &guard.binding)?;
    tx.execute(sql, params![value])?;
    tx.commit()?;
    guard.opened.control.sync_all()?;
    guard.verify()?;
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
    pending_in(&tx, &store.deployment().namespace)
}

pub(super) fn pending_in(conn: &Connection, namespace: &str) -> Result<Option<OutcomeBatch>> {
    let mut statement =
        conn.prepare("SELECT id FROM history_batch WHERE manifest_hash IS NULL LIMIT 2")?;
    let ids = statement
        .query_map([], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    require(ids.len() <= 1)?;
    ids.first()
        .map(|id| load_batch(conn, namespace, id)?.ok_or(CommandError::Format))
        .transpose()
}

fn check_references(
    guard: &ScopeGuard,
    source: &SqliteTaskStore,
    target: &SqliteTaskStore,
) -> Result<(Option<ObjectPin>, Option<OutcomeBatch>)> {
    let head = guard.check_restore_catalog(source, target)?;
    let batch = pending(source)?;
    require(pending(target)? == batch)?;
    Ok((head, batch))
}

fn target_entry<'a>(guard: &ScopeGuard, target: &'a Path) -> Result<(Identity, &'a str)> {
    let dir = &guard.opened.native_parent;
    let stat = dir_stat(dir)?;
    require(
        exact_locator(target)
            && target.parent() == guard.opened.paths.native.parent()
            && stat.st_mode & 0o077 == 0,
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
    head: Option<ObjectPin>,
}

pub(super) fn prepare(guard: &ScopeGuard, target: &Path) -> Result<Prepared> {
    require(guard.opened.format == SidecarFormat::RestoreFixture)?;
    require_no_intent(guard)?;
    let (parent, name) = target_entry(guard, target)?;
    let dir = &guard.opened.native_parent;
    require(absent(dir, name)? && absent(dir, &native_marker(target)?)?)?;
    for suffix in ["-wal", "-shm", "-journal"] {
        require(absent(dir, &format!("{name}{suffix}"))?)?;
    }
    let mut source = guard.open_active_native(false)?;
    let head = guard.check_restore_catalog(&source, &source)?;
    source.deactivate()?;
    let copy = SqliteTaskStore::restore_inactive(&guard.opened.paths.native, target)?;
    let inode = Identity::from(entry(dir, name)?);
    require(!active(&source)? && !active(&copy)? && copy.deployment() == source.deployment())?;
    let (copied_head, batch) = check_references(guard, &source, &copy)?;
    require(copied_head == head)?;
    if let Some(batch) = &batch {
        guard.archive.read_batch_references(batch)?;
    }
    require(inode == entry(dir, name)?.into())?;
    Ok(Prepared {
        source,
        copy,
        batch,
        parent,
        inode,
        head,
    })
}
