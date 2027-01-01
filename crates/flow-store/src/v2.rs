//! SQLite implementation of the `flow-store-api` row interface.
//!
//! Loads and typed writes only: every lifecycle rule is in `flow-engine`.
//! A write transaction is `BEGIN IMMEDIATE`, so SQLite's single writer is the
//! whole lock order; writers of several processes take turns for it (`turns`)
//! so a busy worker cannot pass a waiting command over. The schema is rendered from the shared description and
//! the file carries format marker [`FORMAT`]; anything else is refused on open.

use flow_model::native_task::{Fence, InvocationId, valid_key};
use flow_store_api::schema::{FORMAT, SQLITE_APPLICATION_ID, render_sqlite};
use flow_store_api::*;
use flow_store_api::{automation, retention, values};
use rusqlite::{
    Connection, DropBehavior, OpenFlags, OptionalExtension, Row, Transaction, TransactionBehavior,
    params,
};
use std::cell::Cell;
use std::{fs::OpenOptions, path::Path, time::Duration};

fn db(error: rusqlite::Error) -> StoreError {
    match error.sqlite_error_code() {
        Some(rusqlite::ErrorCode::ConstraintViolation) => StoreError::Conflict(error.to_string()),
        Some(rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked) => {
            StoreError::Transient(error.to_string())
        }
        _ => StoreError::Backend(Box::new(error)),
    }
}

fn corrupt(what: &str) -> StoreError {
    StoreError::Corrupt(what.to_owned())
}

mod read;
mod turns;

pub struct SqliteStore {
    conn: Connection,
    /// `None` for a read-only store, which never writes.
    turns: Option<turns::Turns>,
    wait: Duration,
    /// The commit group of [`Store::group`].
    group: Cell<Group>,
}

/// Where a commit group ([`Store::group`]) stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Group {
    /// None: every transaction is its own `BEGIN IMMEDIATE` ... `COMMIT`.
    Off,
    /// Requested, nothing written yet: the first write transaction begins
    /// the group's `BEGIN IMMEDIATE` in its turn.
    Requested,
    /// The group's transaction is open and holds the writer lock; each
    /// command's transaction is a savepoint of it.
    Open,
    /// SQLite rolled the group's transaction back on its own (an I/O error,
    /// a full disk): what it kept is gone. No command joins it, and its
    /// commit is reported `Unknown`, so each command is resolved by
    /// identity.
    Broken,
}

/// The name of a command's savepoint inside a group. One command's
/// transaction is open at a time (it borrows the store).
const COMMAND: &str = "rflow_command";

/// One command's transaction: its own, or a savepoint of the open group.
/// Both read as the connection.
pub(crate) enum Scope<'c> {
    Own(Transaction<'c>),
    Grouped(Savepoint<'c>),
}

/// A command's savepoint in the open group. Dropped without `commit`, it
/// rolls back exactly what the command applied and leaves the group open.
pub(crate) struct Savepoint<'c> {
    conn: &'c Connection,
    open: bool,
}

impl<'c> Scope<'c> {
    fn savepoint(conn: &'c Connection) -> StoreResult<Self> {
        conn.execute_batch(&format!("SAVEPOINT {COMMAND}"))
            .map_err(db)?;
        Ok(Self::Grouped(Savepoint { conn, open: true }))
    }

    /// Keep what the command applied: durable for its own transaction, in
    /// the group (durable at [`Store::commit_group`]) for a savepoint.
    fn commit(self) -> rusqlite::Result<()> {
        match self {
            Self::Own(tx) => tx.commit(),
            Self::Grouped(mut savepoint) => {
                let released = savepoint.conn.execute_batch(&format!("RELEASE {COMMAND}"));
                // A release that failed keeps nothing: the drop rolls the
                // command back, so the group never holds a write its caller
                // was told failed.
                savepoint.open = released.is_err();
                released
            }
        }
    }
}

impl Drop for Savepoint<'_> {
    fn drop(&mut self) {
        if self.open {
            let _ = self
                .conn
                .execute_batch(&format!("ROLLBACK TO {COMMAND}; RELEASE {COMMAND}"));
        }
    }
}

impl std::ops::Deref for Scope<'_> {
    type Target = Connection;

    fn deref(&self) -> &Connection {
        match self {
            Self::Own(tx) => tx,
            Self::Grouped(savepoint) => savepoint.conn,
        }
    }
}

impl SqliteStore {
    /// Create a fresh, active deployment. An existing file is never adopted.
    ///
    /// The deployment is built under a private name beside `path` and linked
    /// into place only once it is complete, so a concurrent opener sees
    /// either no file or a whole deployment, never a half-initialized one;
    /// of several concurrent initializers exactly one links its file, and
    /// the others fail and leave no file behind.
    pub fn initialize(path: &Path, namespace: &str) -> StoreResult<Self> {
        if !valid_key(namespace) {
            return Err(corrupt("deployment namespace is not a valid key"));
        }
        let backend = |error: std::io::Error| StoreError::Backend(Box::new(error));
        let name = path
            .file_name()
            .ok_or_else(|| backend(std::io::ErrorKind::InvalidInput.into()))?;
        static STAGED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |elapsed| elapsed.as_nanos());
        let serial = STAGED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let mut staged = std::ffi::OsString::from(".");
        staged.push(name);
        staged.push(format!(".init-{}-{serial}-{nonce:x}", std::process::id()));
        let staged = path.with_file_name(staged);
        let remove_staged = || {
            for suffix in ["", "-wal", "-shm"] {
                let mut file = staged.clone().into_os_string();
                file.push(suffix);
                let _ = std::fs::remove_file(file);
            }
        };
        let built = Self::build(&staged, namespace);
        let linked = built.and_then(|()| std::fs::hard_link(&staged, path).map_err(backend));
        remove_staged();
        linked?;
        if let Some(directory) = path.parent().filter(|dir| !dir.as_os_str().is_empty()) {
            std::fs::File::open(directory)
                .and_then(|dir| dir.sync_all())
                .map_err(backend)?;
        }
        Self::open(path)
    }

    /// Write a complete deployment at `path`, a new file, with every page in
    /// the main file (no write-ahead log left) so the file alone is the
    /// deployment.
    fn build(path: &Path, namespace: &str) -> StoreResult<()> {
        let mut file = OpenOptions::new();
        file.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            file.mode(0o600);
        }
        file.open(path)
            .map_err(|error| StoreError::Backend(Box::new(error)))?;
        let mut conn = connect(path, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
        let mode: String = conn
            .query_row("PRAGMA journal_mode = WAL", [], |r| r.get(0))
            .map_err(db)?;
        if mode != "wal" {
            return Err(StoreError::Format {
                found: format!("SQLite journal mode {mode}"),
            });
        }
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(db)?;
        for statement in render_sqlite() {
            tx.execute_batch(&statement).map_err(db)?;
        }
        tx.pragma_update(None, "application_id", SQLITE_APPLICATION_ID)
            .map_err(db)?;
        tx.pragma_update(None, "user_version", FORMAT).map_err(db)?;
        tx.execute(
            "INSERT INTO deployment (singleton, namespace, incarnation, active, format, limits)
             VALUES (1, ?1, lower(hex(randomblob(16))), 1, ?2, 0)",
            params![namespace, FORMAT],
        )
        .map_err(db)?;
        tx.execute(
            "INSERT INTO version_key (singleton, key) VALUES (1, lower(hex(randomblob(32))))",
            [],
        )
        .map_err(db)?;
        let now_ms = host_now_ms();
        tx.execute(
            "INSERT INTO deployment_incarnation (incarnation, activated_at_ms)
             SELECT incarnation, ?1 FROM deployment",
            [now_ms],
        )
        .map_err(db)?;
        // Every maintenance duty has its row from the start.
        for kind in MaintenanceKind::ALL {
            let row = MaintenanceJobRow::initial(*kind, now_ms);
            tx.execute(
                "INSERT INTO maintenance_job (kind, scope, state, epoch, due_at_ms, last_items,
                    total_items, changed_at_ms) VALUES (?1, ?2, ?3, 0, ?4, 0, 0, ?4)",
                params![
                    row.kind.as_str(),
                    row.scope,
                    row.state.as_str(),
                    row.due_at_ms
                ],
            )
            .map_err(db)?;
        }
        tx.commit().map_err(db)?;
        let (busy, _, _): (i64, i64, i64) = conn
            .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?))
            })
            .map_err(db)?;
        if busy != 0 {
            return Err(StoreError::Transient(
                "the new deployment could not be checkpointed".to_owned(),
            ));
        }
        conn.close().map_err(|(_, error)| db(error))
    }

    /// Open an existing v2 deployment. Refuses every other format by name
    /// and changes nothing in a file it refuses.
    pub fn open(path: &Path) -> StoreResult<Self> {
        // Identify the format read-only first: closing a writable connection
        // can checkpoint and remove another format's write-ahead log.
        Self::check_format(&connect_read_only(path)?)?;
        let conn = connect(path, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
        Self::check_format(&conn)?;
        Ok(Self {
            conn,
            turns: Some(turns::Turns::open(path)?),
            wait: turns::WAIT_BOUND,
            group: Cell::new(Group::Off),
        })
    }

    /// Open an existing v2 deployment for reads only. Closing it never
    /// checkpoints or removes the write-ahead log, so a read leaves the
    /// deployment's files as they were.
    pub fn open_read_only(path: &Path) -> StoreResult<Self> {
        let conn = connect_read_only(path)?;
        conn.busy_handler(Some(turns::busy)).map_err(db)?;
        functions(&conn)?;
        Self::check_format(&conn)?;
        Ok(Self {
            conn,
            turns: None,
            wait: turns::WAIT_BOUND,
            group: Cell::new(Group::Off),
        })
    }

    fn check_format(conn: &Connection) -> StoreResult<()> {
        let pragma = |name: &str| {
            conn.pragma_query_value(None, name, |row| row.get::<_, i64>(0))
                .map_err(db)
        };
        let (application, version) = (pragma("application_id")?, pragma("user_version")?);
        if application != i64::from(SQLITE_APPLICATION_ID) || version != FORMAT {
            return Err(StoreError::Format {
                found: format!("SQLite application id {application:#x}, format {version}"),
            });
        }
        let mode: String = conn
            .pragma_query_value(None, "journal_mode", |row| row.get(0))
            .map_err(db)?;
        if mode != "wal" {
            return Err(StoreError::Format {
                found: format!("SQLite journal mode {mode}"),
            });
        }
        Ok(())
    }

    /// Bound how long a write waits while no other write commits, and how
    /// long any statement waits for a lock. Default five seconds. A write
    /// waits its turn behind the other writers for as long as they make
    /// progress (see `turns`).
    pub fn set_wait_bound(&mut self, bound: Duration) -> StoreResult<()> {
        self.wait = bound;
        Ok(())
    }

    /// Begin a command's transaction of `intent`: a write waits for its
    /// turn. In a commit group it is a savepoint of the group's
    /// transaction, which the group's first write begins in its turn.
    fn transaction(&self, intent: Intent) -> StoreResult<Scope<'_>> {
        turns::with_bound(self.wait);
        match (self.group.get(), intent) {
            (Group::Open, _) if self.conn.is_autocommit() => {
                self.group.set(Group::Broken);
                Err(StoreError::Transient(
                    "the commit group's transaction was rolled back".into(),
                ))
            }
            (Group::Open, _) => Scope::savepoint(&self.conn),
            (Group::Broken, _) => Err(StoreError::Transient(
                "the commit group's transaction was rolled back".into(),
            )),
            (Group::Requested, Intent::Write) => {
                let mut tx = self.own(Intent::Write)?;
                // Left open on the connection: the group's transaction,
                // ended by `commit_group` (or rolled back by closing).
                tx.set_drop_behavior(DropBehavior::Ignore);
                drop(tx);
                self.group.set(Group::Open);
                Scope::savepoint(&self.conn)
            }
            _ => Ok(Scope::Own(self.own(intent)?)),
        }
    }

    /// A transaction of its own, outside any group.
    fn own(&self, intent: Intent) -> StoreResult<Transaction<'_>> {
        match (intent, &self.turns) {
            (Intent::Write, Some(turns)) => turns.begin(&self.conn, self.wait),
            (Intent::Write, None) => {
                Transaction::new_unchecked(&self.conn, TransactionBehavior::Immediate).map_err(db)
            }
            (Intent::Read, _) => {
                Transaction::new_unchecked(&self.conn, TransactionBehavior::Deferred).map_err(db)
            }
        }
    }

    #[doc(hidden)]
    pub fn connection(&self) -> &Connection {
        &self.conn
    }

    /// Copy this inactive deployment, as a restore source, into a new file
    /// at `target` from one read snapshot. The copy keeps every row and the
    /// inactive incarnation; it is validated and activated on its own under
    /// a new incarnation. An active source is refused: a copy of a live
    /// deployment would carry fences that are still being presented.
    pub fn restore_copy(&self, target: &Path) -> StoreResult<()> {
        if target.exists() {
            return Err(StoreError::Conflict(
                "restore target exists; an existing file is never adopted".into(),
            ));
        }
        let text = target
            .to_str()
            .ok_or_else(|| corrupt("target path is not text"))?;
        // The copy is as private as a fresh deployment: create it empty
        // with owner-only access, which VACUUM INTO keeps.
        let mut file = OpenOptions::new();
        file.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            file.mode(0o600);
        }
        file.open(target)
            .map_err(|error| StoreError::Backend(Box::new(error)))?;
        // VACUUM INTO reads one snapshot; the copy's own row decides.
        if let Err(error) = self.conn.execute("VACUUM INTO ?1", [text]) {
            let _ = std::fs::remove_file(target);
            return Err(db(error));
        }
        let copy = connect(target, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
        let mode: String = copy
            .query_row("PRAGMA journal_mode = WAL", [], |r| r.get(0))
            .map_err(db)?;
        let active: bool = copy
            .query_row(
                "SELECT active FROM deployment WHERE singleton = 1",
                [],
                |r| r.get(0),
            )
            .map_err(db)?;
        drop(copy);
        if active || mode != "wal" {
            let _ = std::fs::remove_file(target);
            return Err(if active {
                StoreError::Conflict("restore source is active; deactivate it first".into())
            } else {
                StoreError::Format {
                    found: format!("SQLite journal mode {mode}"),
                }
            });
        }
        Self::open(target).map(drop)
    }
}

/// A read-only connection that sets nothing on the file.
fn connect_read_only(path: &Path) -> StoreResult<Connection> {
    Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NOFOLLOW,
    )
    .map_err(db)
}

fn connect(path: &Path, access: OpenFlags) -> StoreResult<Connection> {
    let conn =
        Connection::open_with_flags(path, access | OpenFlags::SQLITE_OPEN_NOFOLLOW).map_err(db)?;
    conn.busy_handler(Some(turns::busy)).map_err(db)?;
    conn.execute_batch("PRAGMA synchronous = FULL;")
        .map_err(db)?;
    functions(&conn)?;
    Ok(conn)
}

/// The SQL functions the shared statements call: `rflow_sha256_hex`, which
/// the run condition anti-join (`automation::finished_runs`) uses to key a
/// run id longer than a request key. Deterministic and pure.
fn functions(conn: &Connection) -> StoreResult<()> {
    use rusqlite::functions::FunctionFlags;
    conn.create_scalar_function(
        flow_store_api::automation::SQLITE_SHA256_HEX,
        1,
        FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_DETERMINISTIC,
        |context| {
            let text: String = context.get(0)?;
            Ok(flow_store_api::automation::sha256_hex(text.as_bytes()))
        },
    )
    .map_err(db)
}

/// SQLite deployments are single-host, so host time is the store clock.
fn host_now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_millis() as i64)
}

impl Store for SqliteStore {
    type Tx<'a> = SqliteTx<'a>;

    fn begin(&mut self, intent: Intent) -> StoreResult<SqliteTx<'_>> {
        Ok(SqliteTx {
            tx: self.transaction(intent)?,
            now_ms: host_now_ms(),
            intent,
        })
    }

    /// SQLite's writer lock is the whole lock order, so the commands of a
    /// group keep their atomicity and order as savepoints of one
    /// `BEGIN IMMEDIATE`. A read-only store does not group.
    fn group(&mut self) -> StoreResult<bool> {
        if self.turns.is_none() {
            return Ok(false);
        }
        if self.group.get() == Group::Off {
            self.group.set(Group::Requested);
        }
        Ok(true)
    }

    fn commit_group(&mut self) -> StoreResult<CommitOutcome> {
        match self.group.replace(Group::Off) {
            Group::Open if self.conn.is_autocommit() => return Ok(CommitOutcome::Unknown),
            Group::Open => {}
            Group::Broken => return Ok(CommitOutcome::Unknown),
            Group::Off | Group::Requested => return Ok(CommitOutcome::Committed),
        }
        Ok(match self.conn.execute_batch("COMMIT") {
            Ok(()) => CommitOutcome::Committed,
            // A failed COMMIT does not say whether the group is durable.
            Err(_) => {
                if !self.conn.is_autocommit() {
                    let _ = self.conn.execute_batch("ROLLBACK");
                }
                CommitOutcome::Unknown
            }
        })
    }

    fn abandon_group(&mut self) -> StoreResult<()> {
        if self.group.replace(Group::Off) == Group::Open && !self.conn.is_autocommit() {
            self.conn.execute_batch("ROLLBACK").map_err(db)?;
        }
        Ok(())
    }
}

pub struct SqliteTx<'a> {
    tx: Scope<'a>,
    now_ms: i64,
    intent: Intent,
}

const INVOCATION: &str = "i.run, i.revision, i.task, i.state, i.epoch, i.retries_used, i.not_before_ms,
    i.deadline_at_ms, i.attempt_timeout_ms, i.definition, i.inputs, i.output_contract, i.output_slots,
    i.loss_policy, i.queue, i.trigger_rule, i.retry, i.failure, i.cancel_requested, i.writes, i.once,
    i.placement, i.checkpoint, i.assets, i.gate";
const WORKER: &str = "incarnation, deployment_incarnation, logical_id, host, registered_at_ms,
    capability_revision, drain_requested_at_ms, last_seen_at_ms, named, exited_at_ms";

fn worker_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<WorkerRow> {
    Ok(WorkerRow {
        incarnation: r.get(0)?,
        deployment_incarnation: r.get(1)?,
        logical_id: r.get(2)?,
        host: r.get(3)?,
        registered_at_ms: r.get(4)?,
        capability_revision: r.get(5)?,
        drain_requested_at_ms: r.get(6)?,
        last_seen_at_ms: r.get(7)?,
        named: r.get(8)?,
        exited_at_ms: r.get(9)?,
    })
}

const MAINTENANCE: &str = "kind, scope, state, epoch, owner_incarnation, lease_until_ms, due_at_ms,
    \"cursor\", last_success_at_ms, last_items, total_items, last_error, changed_at_ms";

fn maintenance_row(r: &Row<'_>) -> rusqlite::Result<MaintenanceJobRow> {
    Ok(MaintenanceJobRow {
        kind: word(r, 0, MaintenanceKind::parse)?,
        scope: r.get(1)?,
        state: word(r, 2, MaintenanceState::parse)?,
        epoch: r.get(3)?,
        owner: r.get(4)?,
        lease_until_ms: r.get(5)?,
        due_at_ms: r.get(6)?,
        cursor: r.get(7)?,
        last_success_at_ms: r.get(8)?,
        last_items: r.get(9)?,
        total_items: r.get(10)?,
        last_error: r.get(11)?,
        changed_at_ms: r.get(12)?,
    })
}
const RESERVATION: &str = "run, task, epoch, kind, name, slice, generation, state";
const ONCE: &str = "name, slice, run, task, epoch, state, repeat_authorised, admitted_at_ms";
const HOLD: &str = "run, task, epoch, reason, commit_id, opened_at_ms, state";
const ATTEMPT: &str = "id, run, task, epoch, worker_incarnation, deployment_incarnation, state,
    lease_until_ms, started_at_ms, ended_at_ms, commit_id, status, outcome, failure_class, report,
    placement";
const RUN: &str =
    "run, revision, parameters, created_at_ms, deadline_at_ms, max_running, tasks, sealed,
    cancel_requested_at_ms, flow, context";

/// Claim discovery: the first claimable invocation of a sealed run after the
/// cursor `(?1, ?2, ?3)` in the queues of JSON array `?4` (`[]` is every queue).
#[doc(hidden)]
pub fn claim_candidate_sql() -> String {
    format!(
        "SELECT {INVOCATION} FROM invocation i JOIN run r ON r.run = i.run
         WHERE i.state IN ('ready', 'retry_wait', 'deferred') AND r.sealed = 1
           AND (?1 IS NULL OR (i.not_before_ms, i.run, i.task) > (?1, ?2, ?3))
           AND (?4 = '[]' OR i.queue IN (SELECT value FROM json_each(?4)))
           AND i.not_before_ms <= ?5
         ORDER BY i.not_before_ms, i.run, i.task LIMIT 1"
    )
}

/// Decode a stored vocabulary word; an unknown word is corruption, not a default.
const UNAVAILABLE: &str =
    "commit_id, slot, state, fault, run, task, epoch, reported_at_ms, reports, cleared_at_ms,
     policy_generation";

fn unavailable_row(r: &Row<'_>) -> rusqlite::Result<InputUnavailableRow> {
    Ok(InputUnavailableRow {
        commit: r.get(0)?,
        slot: r.get(1)?,
        state: word(r, 2, InputFaultState::parse)?,
        fault: word(r, 3, InputFault::parse)?,
        run: r.get(4)?,
        task: r.get(5)?,
        epoch: r.get(6)?,
        reported_at_ms: r.get(7)?,
        reports: r.get(8)?,
        cleared_at_ms: r.get(9)?,
        policy_generation: r.get(10)?,
    })
}

fn word<T>(row: &Row<'_>, column: usize, parse: fn(&str) -> Option<T>) -> rusqlite::Result<T> {
    let text: String = row.get(column)?;
    parse(&text).ok_or_else(|| {
        rusqlite::Error::FromSqlConversionFailure(
            column,
            rusqlite::types::Type::Text,
            format!("unknown stored word {text:?}").into(),
        )
    })
}

fn invocation(row: &Row<'_>) -> rusqlite::Result<InvocationRow> {
    Ok(InvocationRow {
        id: InvocationId {
            run: row.get(0)?,
            revision: row.get(1)?,
            task: row.get(2)?,
        },
        state: word(row, 3, InvocationState::parse)?,
        epoch: row.get(4)?,
        retries_used: row.get(5)?,
        not_before_ms: row.get(6)?,
        deadline_at_ms: row.get(7)?,
        attempt_timeout_ms: row.get(8)?,
        definition: row.get(9)?,
        inputs: row.get(10)?,
        output_contract: row.get(11)?,
        output_slots: row.get(12)?,
        loss_policy: word(row, 13, parse_loss_policy)?,
        queue: row.get(14)?,
        trigger_rule: word(row, 15, TriggerRule::parse)?,
        retry: row.get(16)?,
        failure: row.get(17)?,
        cancel_requested: row.get(18)?,
        writes: row.get(19)?,
        once: row.get(20)?,
        placement: row.get(21)?,
        checkpoint: row.get(22)?,
        assets: row.get(23)?,
        gate: row.get(24)?,
    })
}

fn reservation(row: &Row<'_>) -> rusqlite::Result<ReservationRow> {
    Ok(ReservationRow {
        run: row.get(0)?,
        task: row.get(1)?,
        epoch: row.get(2)?,
        scope: ScopeKey {
            kind: word(row, 3, ScopeKind::parse)?,
            name: row.get(4)?,
            slice: row.get(5)?,
        },
        generation: row.get(6)?,
        state: word(row, 7, ReservationState::parse)?,
    })
}

fn once(row: &Row<'_>) -> rusqlite::Result<OnceRow> {
    Ok(OnceRow {
        scope: ScopeKey {
            kind: ScopeKind::Asset,
            name: row.get(0)?,
            slice: row.get(1)?,
        },
        run: row.get(2)?,
        task: row.get(3)?,
        epoch: row.get(4)?,
        state: word(row, 5, OnceState::parse)?,
        repeat_authorised: row.get(6)?,
        admitted_at_ms: row.get(7)?,
    })
}

fn hold(row: &Row<'_>) -> rusqlite::Result<HoldRow> {
    Ok(HoldRow {
        run: row.get(0)?,
        task: row.get(1)?,
        epoch: row.get(2)?,
        reason: word(row, 3, HoldReason::parse)?,
        commit: row.get(4)?,
        opened_at_ms: row.get(5)?,
        state: word(row, 6, HoldState::parse)?,
    })
}

fn attempt(row: &Row<'_>, revision: &str) -> rusqlite::Result<AttemptRow> {
    let status: Option<String> = row.get(11)?;
    Ok(AttemptRow {
        id: row.get(0)?,
        invocation: InvocationId {
            run: row.get(1)?,
            revision: revision.to_owned(),
            task: row.get(2)?,
        },
        epoch: row.get(3)?,
        worker_incarnation: row.get(4)?,
        deployment_incarnation: row.get(5)?,
        state: word(row, 6, AttemptState::parse)?,
        lease_until_ms: row.get(7)?,
        started_at_ms: row.get(8)?,
        ended_at_ms: row.get(9)?,
        commit: row.get(10)?,
        status: match status {
            Some(_) => Some(word(row, 11, parse_outcome_status)?),
            None => None,
        },
        outcome: row.get(12)?,
        failure_class: row.get(13)?,
        report: row.get(14)?,
        placement: row.get(15)?,
    })
}

fn run_row(row: &Row<'_>) -> rusqlite::Result<RunRow> {
    Ok(RunRow {
        run: row.get(0)?,
        revision: row.get(1)?,
        parameters: row.get(2)?,
        created_at_ms: row.get(3)?,
        deadline_at_ms: row.get(4)?,
        max_running: row.get(5)?,
        tasks: row.get(6)?,
        sealed: row.get(7)?,
        cancel_requested_at_ms: row.get(8)?,
        flow: row.get(9)?,
        context: row.get(10)?,
    })
}

const PROJECT_REVISION: &str = "generation, project, plan_digest, desired_digest, document, actor,
    source_ref, applied_at_ms";

fn project_revision_row(row: &Row<'_>) -> rusqlite::Result<ProjectRevisionRow> {
    Ok(ProjectRevisionRow {
        generation: row.get(0)?,
        project: row.get(1)?,
        plan_digest: row.get(2)?,
        desired_digest: row.get(3)?,
        document: row.get(4)?,
        actor: row.get(5)?,
        source_ref: row.get(6)?,
        applied_at_ms: row.get(7)?,
    })
}

const FLOW: &str = "name, revision, state, managed_by, digest, document, changed_generation";

fn flow_row(row: &Row<'_>) -> rusqlite::Result<FlowRow> {
    Ok(FlowRow {
        name: row.get(0)?,
        revision: row.get(1)?,
        state: word(row, 2, FlowState::parse)?,
        managed_by: row.get(3)?,
        digest: row.get(4)?,
        document: row.get(5)?,
        changed_generation: row.get(6)?,
    })
}

const RESOURCE: &str = "kind, name, digest, document, managed_by, changed_generation";

fn resource_row(row: &Row<'_>) -> rusqlite::Result<ResourceRow> {
    Ok(ResourceRow {
        kind: word(row, 0, ResourceKind::parse)?,
        name: row.get(1)?,
        digest: row.get(2)?,
        document: row.get(3)?,
        managed_by: row.get(4)?,
        changed_generation: row.get(5)?,
    })
}

impl SqliteTx<'_> {
    fn deployment(&self) -> StoreResult<DeploymentRow> {
        let row = self
            .tx
            .query_row(
                "SELECT namespace, incarnation, active, format, limits FROM deployment WHERE singleton = 1",
                [],
                |r| {
                    Ok(DeploymentRow {
                        namespace: r.get(0)?,
                        incarnation: r.get(1)?,
                        active: r.get(2)?,
                        format: r.get(3)?,
                        limits: r.get(4)?,
                    })
                },
            )
            .optional()
            .map_err(db)?;
        match row {
            Some(row) if row.format == FORMAT => Ok(row),
            Some(row) => Err(StoreError::Format {
                found: format!("execution format {}", row.format),
            }),
            None => Err(StoreError::Format {
                found: "no deployment".into(),
            }),
        }
    }

    fn run(&self, run: &str) -> StoreResult<Option<RunRow>> {
        self.tx
            .prepare(&format!("SELECT {RUN} FROM run WHERE run = ?1"))
            .and_then(|mut query| query.query_row([run], run_row).optional())
            .map_err(db)
    }

    fn invocation(&self, id: &InvocationId) -> StoreResult<Option<InvocationRow>> {
        self.tx
            .prepare(&format!(
                "SELECT {INVOCATION} FROM invocation i WHERE (i.run, i.task, i.revision) = (?1, ?2, ?3)"
            ))
            .and_then(|mut query| query.query_row(params![id.run, id.task, id.revision], invocation).optional())
            .map_err(db)
    }

    /// The attempt matching `filter`; its invocation's revision is joined in.
    fn attempt_where(
        &self,
        filter: &str,
        values: &[&dyn rusqlite::ToSql],
    ) -> StoreResult<Option<AttemptRow>> {
        let sql = format!(
            "SELECT {ATTEMPT}, (SELECT revision FROM invocation i WHERE (i.run, i.task) = (attempt.run, attempt.task))
             FROM attempt WHERE {filter}"
        );
        self.tx
            .prepare(&sql)
            .and_then(|mut query| {
                query
                    .query_row(values, |row| attempt(row, &row.get::<_, String>(16)?))
                    .optional()
            })
            .map_err(db)
    }

    fn current_attempt(&self, row: &InvocationRow) -> StoreResult<Option<AttemptRow>> {
        self.attempt_where(
            "(run, task, epoch) = (?1, ?2, ?3)",
            params![row.id.run, row.id.task, row.epoch],
        )
    }

    /// `row` with its counts and its first edges: the one from `from`, or
    /// every one.
    fn dependent(&self, row: InvocationRow, from: Option<&str>) -> StoreResult<Dependent> {
        let counts = self
            .tx
            .prepare(
                "SELECT predecessors_open, predecessors_succeeded, predecessors_failed,
                        predecessors_skipped, predecessors_ordering
                 FROM invocation WHERE (run, task) = (?1, ?2)",
            )
            .and_then(|mut query| {
                query.query_row(params![row.id.run, row.id.task], |r| {
                    Ok(PredecessorCounts {
                        open: r.get(0)?,
                        succeeded: r.get(1)?,
                        failed: r.get(2)?,
                        skipped: r.get(3)?,
                        ordering: r.get(4)?,
                    })
                })
            })
            .map_err(db)?;
        // Every first edge, or the one from `from` and those not counted
        // yet (`pending`), each read by its own index.
        let sql = if from.is_none() {
            "SELECT e.predecessor, e.kind, e.seen, p.state FROM edge e
             JOIN invocation p ON (p.run, p.task) = (e.run, e.predecessor)
             WHERE (e.run, e.task) = (?1, ?2) AND e.binding = 0 AND ?3 IS NULL
             ORDER BY e.predecessor"
        } else {
            "SELECT e.predecessor, e.kind, e.seen, p.state FROM edge e
             JOIN invocation p ON (p.run, p.task) = (e.run, e.predecessor)
             WHERE e.run = ?1 AND e.task = ?2 AND e.predecessor = ?3 AND e.binding = 0
             UNION ALL
             SELECT e.predecessor, e.kind, e.seen, p.state FROM edge e INDEXED BY edge_pending
             JOIN invocation p ON (p.run, p.task) = (e.run, e.predecessor)
             WHERE e.run = ?1 AND e.task = ?2 AND e.seen IN ('pending')
               AND e.predecessor <> ?3 AND e.binding = 0
             ORDER BY 1"
        };
        let mut query = self.tx.prepare(sql).map_err(db)?;
        let edges = query
            .query_map(params![row.id.run, row.id.task, from], |r| {
                Ok(DependentEdge {
                    predecessor: r.get(0)?,
                    kind: word(r, 1, EdgeKind::parse)?,
                    seen: word(r, 2, PredecessorOutcome::parse)?,
                    state: word(r, 3, InvocationState::parse)?,
                })
            })
            .and_then(Iterator::collect)
            .map_err(db)?;
        Ok(Dependent {
            invocation: row,
            counts,
            edges,
        })
    }

    /// The `waiting` invocations among `tasks` of `run`, each with its edge from `from`.
    fn waiting_dependents(
        &self,
        run: &str,
        from: &str,
        tasks: &[String],
    ) -> StoreResult<Vec<Dependent>> {
        let mut query = self
            .tx
            .prepare(&format!(
                "SELECT {INVOCATION} FROM invocation i
                 WHERE (i.run, i.task) = (?1, ?2) AND i.state IN ('waiting')"
            ))
            .map_err(db)?;
        let mut dependents = Vec::new();
        for task in tasks {
            if let Some(row) = query
                .query_row(params![run, task], invocation)
                .optional()
                .map_err(db)?
            {
                dependents.push(self.dependent(row, Some(from))?);
            }
        }
        Ok(dependents)
    }

    /// Up to `limit` successor tasks of `task` after `after`, ascending.
    fn successors(
        &self,
        run: &str,
        task: &str,
        after: Option<&str>,
        limit: i64,
    ) -> StoreResult<Vec<String>> {
        self.tx
            .prepare(
                "SELECT task FROM edge WHERE (run, predecessor) = (?1, ?2) AND binding = 0
                 AND (?3 IS NULL OR task > ?3) ORDER BY task LIMIT ?4",
            )
            .and_then(|mut query| {
                query
                    .query_map(params![run, task, after, limit], |r| r.get(0))
                    .and_then(Iterator::collect)
            })
            .map_err(db)
    }
}

impl Tx for SqliteTx<'_> {
    fn load_deployment(&mut self) -> StoreResult<(DeploymentRow, i64)> {
        Ok((self.deployment()?, self.now_ms))
    }

    fn fresh_id(&mut self) -> StoreResult<String> {
        self.tx
            .query_row("SELECT lower(hex(randomblob(16)))", [], |r| r.get(0))
            .map_err(db)
    }

    fn load_submit_context(&mut self, run: &str) -> StoreResult<SubmitContext> {
        Ok(SubmitContext {
            now_ms: self.now_ms,
            deployment: self.deployment()?,
            run: self.run(run)?,
            submitted: self
                .tx
                .query_row(
                    "SELECT count(*) FROM invocation WHERE run = ?1",
                    [run],
                    |r| r.get(0),
                )
                .map_err(db)?,
        })
    }

    fn load_claim_context(
        &mut self,
        selector: &ClaimSelector,
    ) -> StoreResult<Option<ClaimContext>> {
        let deployment = self.deployment()?;
        let candidate = match &selector.only {
            Some(id) => self.invocation(id)?,
            None => {
                let queues =
                    serde_json::to_string(&selector.queues).map_err(|_| corrupt("queue list"))?;
                let after = selector.after.as_ref();
                self.tx
                    .prepare(&claim_candidate_sql())
                    .and_then(|mut query| {
                        query
                            .query_row(
                                params![
                                    after.map(|cursor| cursor.not_before_ms),
                                    after.map(|cursor| cursor.run.as_str()),
                                    after.map(|cursor| cursor.task.as_str()),
                                    queues,
                                    selector.due_by_ms.unwrap_or(self.now_ms)
                                ],
                                invocation,
                            )
                            .optional()
                    })
                    .map_err(db)?
            }
        };
        let Some(candidate) = candidate else {
            return Ok(None);
        };
        let id = &candidate.id;
        let worker = self
            .tx
            .prepare(&format!(
                "SELECT {WORKER} FROM worker WHERE incarnation = ?1"
            ))
            .and_then(|mut query| {
                query
                    .query_row([&selector.worker_incarnation], worker_row)
                    .optional()
            })
            .map_err(db)?;
        let predecessors = self
            .tx
            .prepare(
                "SELECT e.predecessor, e.kind, e.slot, e.parameter, e.optional, p.state,
                        a.commit_id, a.epoch, a.attempt, a.status, a.outcome, a.accepted_at_ms,
                        e.binding, e.seen
                 FROM edge e JOIN invocation p ON (p.run, p.task) = (e.run, e.predecessor)
                 LEFT JOIN binding b ON (b.run, b.task) = (e.run, e.predecessor)
                 LEFT JOIN acceptance a ON a.commit_id = coalesce(b.commit_id,
                     (SELECT own.commit_id FROM acceptance own
                      WHERE (own.run, own.task) = (e.run, e.predecessor)))
                 WHERE (e.run, e.task) = (?1, ?2) ORDER BY e.predecessor, e.binding",
            )
            .and_then(|mut query| {
                query
                    .query_map(params![id.run, id.task], |r| {
                        let predecessor: String = r.get(0)?;
                        let commit: Option<String> = r.get(6)?;
                        let acceptance = match commit {
                            None => None,
                            Some(commit) => Some(AcceptanceRow {
                                commit,
                                invocation: InvocationId {
                                    task: predecessor.clone(),
                                    ..id.clone()
                                },
                                epoch: r.get(7)?,
                                attempt: r.get(8)?,
                                status: word(r, 9, parse_outcome_status)?,
                                outcome: r.get(10)?,
                                accepted_at_ms: r.get(11)?,
                            }),
                        };
                        Ok(Predecessor {
                            edge: EdgeRow {
                                run: id.run.clone(),
                                task: id.task.clone(),
                                predecessor,
                                kind: word(r, 1, EdgeKind::parse)?,
                                slot: r.get(2)?,
                                parameter: r.get(3)?,
                                optional: r.get(4)?,
                                binding: r.get(12)?,
                                seen: word(r, 13, PredecessorOutcome::parse)?,
                            },
                            state: word(r, 5, InvocationState::parse)?,
                            acceptance,
                        })
                    })
                    .and_then(Iterator::collect)
            })
            .map_err(db)?;
        Ok(Some(ClaimContext {
            now_ms: self.now_ms,
            deployment,
            worker,
            run: self
                .run(&id.run)?
                .ok_or_else(|| corrupt("invocation without run"))?,
            run_running: self
                .tx
                .prepare("SELECT count(*) FROM invocation WHERE run = ?1 AND state IN ('running')")
                .and_then(|mut query| query.query_row([&id.run], |r| r.get(0)))
                .map_err(db)?,
            predecessors,
            invocation: candidate,
            scopes: ScopeContext::default(),
            inputs: InputContext::default(),
            placement: PlacementContext::default(),
            checkpoint: None,
            run_limit: None,
            gate: Default::default(),
            asset_inputs: Default::default(),
            limits: Default::default(),
            consumers: Default::default(),
        }))
    }

    fn load_completion_context(
        &mut self,
        fence: &Fence,
        commit: Option<&str>,
        fanout: u32,
    ) -> StoreResult<CompletionContext> {
        let id = &fence.invocation;
        let dependents = match commit {
            None => Dependents::Loaded(Vec::new()),
            Some(_) => {
                let successors = self.successors(&id.run, &id.task, None, i64::from(fanout) + 1)?;
                if successors.len() > fanout as usize {
                    Dependents::Deferred
                } else {
                    Dependents::Loaded(self.waiting_dependents(&id.run, &id.task, &successors)?)
                }
            }
        };
        Ok(CompletionContext {
            now_ms: self.now_ms,
            deployment: self.deployment()?,
            run: self.run(&id.run)?,
            invocation: self.invocation(id)?,
            attempt: self.attempt_where("id = ?1", params![fence.attempt])?,
            prior: match commit {
                Some(commit) => self.attempt_where("commit_id = ?1", params![commit])?,
                None => None,
            },
            dependents,
        })
    }

    fn load_settle_context(&mut self, id: &InvocationId) -> StoreResult<SettleContext> {
        let invocation = self.invocation(id)?;
        Ok(SettleContext {
            now_ms: self.now_ms,
            deployment: self.deployment()?,
            run: self.run(&id.run)?,
            attempt: match &invocation {
                Some(row) => self.current_attempt(row)?,
                None => None,
            },
            invocation,
        })
    }

    // One writer at a time: the write transaction is every scope lock.
    fn load_scopes(&mut self, keys: &[ScopeKey], _wait: bool) -> StoreResult<ScopeContext> {
        let mut context = ScopeContext::default();
        let mut generation = self
            .tx
            .prepare("SELECT generation FROM scope_generation WHERE (kind, name) = (?1, ?2)")
            .map_err(db)?;
        let mut reservations = self
            .tx
            .prepare(&format!(
                "SELECT {RESERVATION} FROM reservation
                 WHERE kind = ?1 AND name = ?2 AND state IN ('reserved', 'held')
                   AND (slice = ?3 OR slice = '' OR ?3 = '')
                 ORDER BY slice, run, task, epoch"
            ))
            .map_err(db)?;
        let mut admissions = self
            .tx
            .prepare(&format!(
                "SELECT {ONCE} FROM once_admission
                 WHERE name = ?1 AND (slice = ?2 OR slice = '' OR ?2 = '')
                 ORDER BY slice LIMIT {SCOPE_PAGE}"
            ))
            .map_err(db)?;
        for key in keys {
            let kind = key.kind.as_str();
            if context
                .generations
                .last()
                .is_none_or(|(known, name, _)| (*known, name) != (key.kind, &key.name))
            {
                let current: Option<i64> = generation
                    .query_row(params![kind, key.name], |row| row.get(0))
                    .optional()
                    .map_err(db)?;
                context
                    .generations
                    .push((key.kind, key.name.clone(), current.unwrap_or(0)));
            }
            let rows: Vec<ReservationRow> = reservations
                .query_map(params![kind, key.name, key.slice], reservation)
                .and_then(Iterator::collect)
                .map_err(db)?;
            for row in rows {
                if !context.reservations.contains(&row) {
                    context.reservations.push(row);
                }
            }
            if key.kind == ScopeKind::Asset {
                let rows: Vec<OnceRow> = admissions
                    .query_map(params![key.name, key.slice], once)
                    .and_then(Iterator::collect)
                    .map_err(db)?;
                for row in rows {
                    if !context.once.contains(&row) {
                        context.once.push(row);
                    }
                }
            }
        }
        Ok(context)
    }

    fn load_hold(&mut self, run: &str, task: &str, epoch: i64) -> StoreResult<Option<HoldDetail>> {
        let found = self
            .tx
            .prepare(&format!(
                "SELECT {HOLD} FROM hold WHERE (run, task, epoch) = (?1, ?2, ?3)"
            ))
            .and_then(|mut query| query.query_row(params![run, task, epoch], hold).optional())
            .map_err(db)?;
        let Some(found) = found else {
            return Ok(None);
        };
        let reservations = self
            .tx
            .prepare(&format!(
                "SELECT {RESERVATION} FROM reservation WHERE (run, task, epoch) = (?1, ?2, ?3)
                 ORDER BY kind, name, slice"
            ))
            .and_then(|mut query| {
                query
                    .query_map(params![run, task, epoch], reservation)
                    .and_then(Iterator::collect)
            })
            .map_err(db)?;
        let resolutions = self
            .tx
            .prepare(
                "SELECT run, task, epoch, action, actor, explanation, evidence, commit_id, scopes,
                        digest, at_ms
                 FROM resolution WHERE (run, task, epoch) = (?1, ?2, ?3) ORDER BY action",
            )
            .and_then(|mut query| {
                query
                    .query_map(params![run, task, epoch], |row| {
                        Ok(ResolutionRow {
                            run: row.get(0)?,
                            task: row.get(1)?,
                            epoch: row.get(2)?,
                            action: word(row, 3, ResolutionAction::parse)?,
                            actor: row.get(4)?,
                            explanation: row.get(5)?,
                            evidence: row.get(6)?,
                            commit: row.get(7)?,
                            scopes: row.get(8)?,
                            digest: row.get(9)?,
                            at_ms: row.get(10)?,
                        })
                    })
                    .and_then(Iterator::collect)
            })
            .map_err(db)?;
        let mut limits = flow_store_api::limits::reservations_of(&mut self.session(), run, task)?;
        limits.retain(|row| row.epoch == epoch);
        Ok(Some(HoldDetail {
            hold: found,
            reservations,
            resolutions,
            limits,
        }))
    }

    fn load_holds(
        &mut self,
        after: Option<&(String, String, i64)>,
        limit: u32,
    ) -> StoreResult<Vec<HoldRow>> {
        self.deployment()?;
        let (run, task, epoch) = match after {
            Some((run, task, epoch)) => (Some(run), Some(task), Some(epoch)),
            None => (None, None, None),
        };
        self.tx
            .prepare(&format!(
                "SELECT {HOLD} FROM hold
                 WHERE state IN ('open') AND (?1 IS NULL OR (run, task, epoch) > (?1, ?2, ?3))
                 ORDER BY run, task, epoch LIMIT ?4"
            ))
            .and_then(|mut query| {
                query
                    .query_map(params![run, task, epoch, limit], hold)
                    .and_then(Iterator::collect)
            })
            .map_err(db)
    }

    fn load_run_page(
        &mut self,
        run: &str,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<RunPage> {
        let rows: Vec<InvocationRow> = self
            .tx
            .prepare(&format!(
                "SELECT {INVOCATION} FROM invocation i
                 WHERE i.run = ?1 AND (?2 IS NULL OR i.task > ?2) ORDER BY i.task LIMIT ?3"
            ))
            .and_then(|mut query| {
                query
                    .query_map(params![run, after, limit], invocation)
                    .and_then(Iterator::collect)
            })
            .map_err(db)?;
        Ok(RunPage {
            now_ms: self.now_ms,
            deployment: self.deployment()?,
            run: self.run(run)?,
            tasks: rows
                .into_iter()
                .map(|row| Ok((self.current_attempt(&row)?, row)))
                .map(|pair: StoreResult<_>| pair.map(|(attempt, row)| (row, attempt)))
                .collect::<StoreResult<_>>()?,
        })
    }

    fn load_propagation(&mut self, limit: u32) -> StoreResult<Option<PropagationPage>> {
        self.deployment()?;
        let row = self
            .tx
            .query_row(
                "SELECT run, task, after_task FROM propagation ORDER BY run, task LIMIT 1",
                [],
                |r| {
                    Ok(PropagationRow {
                        run: r.get(0)?,
                        task: r.get(1)?,
                        after: r.get(2)?,
                    })
                },
            )
            .optional()
            .map_err(db)?;
        let Some(row) = row else {
            return Ok(None);
        };
        let mut examined = self.successors(
            &row.run,
            &row.task,
            row.after.as_deref(),
            i64::from(limit) + 1,
        )?;
        let more = examined.len() > limit as usize;
        examined.truncate(limit as usize);
        Ok(Some(PropagationPage {
            dependents: self.waiting_dependents(&row.run, &row.task, &examined)?,
            next: examined.pop().filter(|_| more),
            row,
            moved: false,
        }))
    }

    fn load_waiting(
        &mut self,
        after: Option<&InvocationId>,
        limit: u32,
    ) -> StoreResult<WaitingPage> {
        self.deployment()?;
        let mut rows: Vec<InvocationRow> = self
            .tx
            .prepare(&format!(
                "SELECT {INVOCATION} FROM invocation i JOIN run r ON r.run = i.run
                 WHERE i.state IN ('waiting') AND r.sealed = 1
                   AND (?1 IS NULL OR (i.run, i.task) > (?1, ?2))
                 ORDER BY i.run, i.task LIMIT ?3"
            ))
            .and_then(|mut query| {
                query
                    .query_map(
                        params![
                            after.map(|id| id.run.as_str()),
                            after.map(|id| id.task.as_str()),
                            i64::from(limit) + 1
                        ],
                        invocation,
                    )
                    .and_then(Iterator::collect)
            })
            .map_err(db)?;
        let more = rows.len() > limit as usize;
        rows.truncate(limit as usize);
        Ok(WaitingPage {
            next: rows.last().filter(|_| more).map(|row| row.id.clone()),
            dependents: rows
                .into_iter()
                .map(|row| self.dependent(row, None))
                .collect::<StoreResult<_>>()?,
        })
    }

    fn load_attempt_by_commit(&mut self, commit: &str) -> StoreResult<Option<AttemptRow>> {
        self.deployment()?;
        self.attempt_where("commit_id = ?1", params![commit])
    }

    fn load_checkpoint(
        &mut self,
        run: &str,
        task: &str,
        epoch: Option<i64>,
    ) -> StoreResult<Option<CheckpointRow>> {
        self.tx
            .query_row(
                "SELECT run, task, epoch, commit_id, codec_contract, representation, store, bytes,
                        size, digest, delay_ms, wake_at_ms, committed_at_ms
                 FROM checkpoint WHERE (run, task) = (?1, ?2) AND (?3 IS NULL OR epoch = ?3)
                 ORDER BY epoch DESC LIMIT 1",
                params![run, task, epoch],
                |r| {
                    Ok(CheckpointRow {
                        run: r.get(0)?,
                        task: r.get(1)?,
                        epoch: r.get(2)?,
                        commit: r.get(3)?,
                        codec_contract: r.get(4)?,
                        representation: word(r, 5, Representation::parse)?,
                        store: r.get(6)?,
                        bytes: r.get(7)?,
                        size: r.get(8)?,
                        digest: r.get(9)?,
                        delay_ms: r.get(10)?,
                        wake_at_ms: r.get(11)?,
                        committed_at_ms: r.get(12)?,
                    })
                },
            )
            .optional()
            .map_err(db)
    }

    fn load_outputs(&mut self, commit: &str) -> StoreResult<Vec<OutputRow>> {
        self.tx
            .prepare(
                "SELECT commit_id, slot, codec_contract, representation, store, bytes, size, digest,
                        expired_at_ms
                 FROM output WHERE commit_id = ?1 ORDER BY slot",
            )
            .and_then(|mut query| {
                query
                    .query_map([commit], |r| {
                        Ok(OutputRow {
                            commit: r.get(0)?,
                            slot: r.get(1)?,
                            codec_contract: r.get(2)?,
                            representation: word(r, 3, Representation::parse)?,
                            store: r.get(4)?,
                            bytes: r.get(5)?,
                            size: r.get(6)?,
                            digest: r.get(7)?,
                            expired_at_ms: r.get(8)?,
                        })
                    })
                    .and_then(Iterator::collect)
            })
            .map_err(db)
    }

    fn load_asset_records(
        &mut self,
        commit: &str,
    ) -> StoreResult<(Vec<MaterializationRow>, Vec<CheckResultRow>)> {
        let partition = |key: String| (!key.is_empty()).then_some(key);
        let materializations = self
            .tx
            .prepare(
                "SELECT commit_id, asset, partition_key, run, task, epoch, attempt, slot, size,
                        digest, accepted_at_ms, coverage, order_key
                 FROM materialization WHERE commit_id = ?1 ORDER BY asset, partition_key",
            )
            .and_then(|mut query| {
                query
                    .query_map([commit], |r| {
                        Ok(MaterializationRow {
                            commit: r.get(0)?,
                            asset: r.get(1)?,
                            partition: partition(r.get(2)?),
                            run: r.get(3)?,
                            task: r.get(4)?,
                            epoch: r.get(5)?,
                            attempt: r.get(6)?,
                            slot: r.get(7)?,
                            size: r.get(8)?,
                            digest: r.get(9)?,
                            accepted_at_ms: r.get(10)?,
                            coverage: word(r, 11, flow_store_api::partitions::Coverage::parse)?,
                            order_key: r.get(12)?,
                        })
                    })
                    .and_then(Iterator::collect)
            })
            .map_err(db)?;
        let checks = self
            .tx
            .prepare(
                "SELECT commit_id, check_name, asset, partition_key, run, task, severity, verdict,
                        accepted_at_ms
                 FROM check_result WHERE commit_id = ?1 ORDER BY check_name, partition_key",
            )
            .and_then(|mut query| {
                query
                    .query_map([commit], |r| {
                        Ok(CheckResultRow {
                            commit: r.get(0)?,
                            check: r.get(1)?,
                            asset: r.get(2)?,
                            partition: partition(r.get(3)?),
                            run: r.get(4)?,
                            task: r.get(5)?,
                            severity: word(r, 6, CheckSeverity::parse)?,
                            verdict: word(r, 7, CheckVerdict::parse)?,
                            accepted_at_ms: r.get(8)?,
                        })
                    })
                    .and_then(Iterator::collect)
            })
            .map_err(db)?;
        Ok((materializations, checks))
    }

    fn load_output_schemas(
        &mut self,
        commit: &str,
    ) -> StoreResult<Vec<(OutputSchemaRow, ObservedSchemaRow)>> {
        self.tx
            .prepare(
                "SELECT o.commit_id, o.slot, o.run, o.task, o.schema_digest, o.row_count, o.shape,
                        s.digest, s.format, s.body
                 FROM output_schema o JOIN observed_schema s ON s.digest = o.schema_digest
                 WHERE o.commit_id = ?1 ORDER BY o.slot",
            )
            .and_then(|mut query| {
                query
                    .query_map([commit], |r| {
                        Ok((
                            OutputSchemaRow {
                                commit: r.get(0)?,
                                slot: r.get(1)?,
                                run: r.get(2)?,
                                task: r.get(3)?,
                                schema: r.get(4)?,
                                rows: r.get(5)?,
                                shape: r.get(6)?,
                            },
                            ObservedSchemaRow {
                                digest: r.get(7)?,
                                format: r.get(8)?,
                                body: r.get(9)?,
                            },
                        ))
                    })
                    .and_then(Iterator::collect)
            })
            .map_err(db)
    }

    fn load_inputs(&mut self, commits: &[String]) -> StoreResult<InputContext> {
        let mut commits: Vec<&String> = commits.iter().collect();
        commits.sort();
        commits.dedup();
        let mut context = InputContext::default();
        let mut heads = self
            .tx
            .prepare(
                "SELECT commit_id, slot, codec_contract, representation, store, size, digest,
                        expired_at_ms
                 FROM output WHERE commit_id = ?1 ORDER BY slot",
            )
            .map_err(db)?;
        let mut records = self
            .tx
            .prepare(&format!(
                "SELECT {UNAVAILABLE} FROM input_unavailable WHERE commit_id = ?1 ORDER BY slot"
            ))
            .map_err(db)?;
        for commit in commits {
            let rows = heads
                .query_map([commit], |r| {
                    Ok(OutputHead {
                        commit: r.get(0)?,
                        slot: r.get(1)?,
                        codec_contract: r.get(2)?,
                        representation: word(r, 3, Representation::parse)?,
                        store: r.get(4)?,
                        size: r.get(5)?,
                        digest: r.get(6)?,
                        expired_at_ms: r.get(7)?,
                    })
                })
                .and_then(Iterator::collect::<rusqlite::Result<Vec<_>>>)
                .map_err(db)?;
            context.outputs.extend(rows);
            let rows = records
                .query_map([commit], unavailable_row)
                .and_then(Iterator::collect::<rusqlite::Result<Vec<_>>>)
                .map_err(db)?;
            context.unavailable.extend(rows);
        }
        Ok(context)
    }

    fn load_unavailable(
        &mut self,
        after: Option<&(String, String)>,
        limit: u32,
    ) -> StoreResult<Vec<InputUnavailableRow>> {
        let (commit, slot) = match after {
            Some((commit, slot)) => (Some(commit), Some(slot)),
            None => (None, None),
        };
        self.tx
            .prepare(&format!(
                "SELECT {UNAVAILABLE} FROM input_unavailable
                 WHERE state IN ('open') AND (?1 IS NULL OR (commit_id, slot) > (?1, ?2))
                 ORDER BY commit_id, slot LIMIT ?3"
            ))
            .and_then(|mut query| {
                query
                    .query_map(params![commit, slot, limit], unavailable_row)
                    .and_then(Iterator::collect)
            })
            .map_err(db)
    }

    fn load_expiring(&mut self, limit: u32) -> StoreResult<Vec<(InvocationId, i64)>> {
        self.tx
            .prepare(
                "SELECT a.run, i.revision, a.task, a.lease_until_ms
                 FROM attempt a JOIN invocation i ON (i.run, i.task) = (a.run, a.task)
                 WHERE a.state IN ('running') ORDER BY a.lease_until_ms, a.run, a.task LIMIT ?1",
            )
            .and_then(|mut query| {
                query
                    .query_map([limit], |r| {
                        let id = InvocationId {
                            run: r.get(0)?,
                            revision: r.get(1)?,
                            task: r.get(2)?,
                        };
                        Ok((id, r.get(3)?))
                    })
                    .and_then(Iterator::collect)
            })
            .map_err(db)
    }

    fn load_runs(&mut self, after: Option<&str>, limit: u32) -> StoreResult<Vec<RunRow>> {
        self.deployment()?;
        self.tx
            .prepare(&format!(
                "SELECT {RUN} FROM run WHERE ?1 IS NULL OR run > ?1 ORDER BY run LIMIT ?2"
            ))
            .and_then(|mut query| {
                query
                    .query_map(params![after, limit], run_row)
                    .and_then(Iterator::collect)
            })
            .map_err(db)
    }

    fn list_runs(&mut self, query: &RunQuery<'_>) -> StoreResult<Vec<ListedRun>> {
        flow_store_api::run_list::list(&mut self.session(), query)
    }

    fn load_worker(&mut self, incarnation: &str) -> StoreResult<Option<WorkerRow>> {
        self.deployment()?;
        self.tx
            .prepare(&format!(
                "SELECT {WORKER} FROM worker WHERE incarnation = ?1"
            ))
            .and_then(|mut query| query.query_row([incarnation], worker_row).optional())
            .map_err(db)
    }

    fn load_workers(&mut self, after: Option<&str>, limit: u32) -> StoreResult<Vec<WorkerRow>> {
        self.deployment()?;
        self.tx
            .prepare(&format!(
                "SELECT {WORKER} FROM worker WHERE ?1 IS NULL OR incarnation > ?1
                 ORDER BY incarnation LIMIT ?2"
            ))
            .and_then(|mut query| {
                query
                    .query_map(params![after, limit], worker_row)
                    .and_then(Iterator::collect)
            })
            .map_err(db)
    }

    fn load_open_workers(
        &mut self,
        logical_id: &str,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<WorkerRow>> {
        self.deployment()?;
        self.tx
            .prepare(&format!(
                "SELECT {WORKER} FROM worker
                 WHERE logical_id = ?1 AND exited_at_ms IS NULL
                   AND (?3 IS NULL OR incarnation > ?3)
                 ORDER BY incarnation LIMIT ?2"
            ))
            .and_then(|mut query| {
                query
                    .query_map(params![logical_id, limit, after], worker_row)
                    .and_then(Iterator::collect)
            })
            .map_err(db)
    }

    fn load_unreferenced_workers(
        &mut self,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<WorkerRow>> {
        self.deployment()?;
        self.tx
            .prepare(&format!(
                "SELECT {WORKER} FROM worker w WHERE (?1 IS NULL OR w.incarnation > ?1)
                   AND NOT EXISTS (SELECT 1 FROM attempt a
                                   WHERE a.worker_incarnation = w.incarnation)
                   AND NOT EXISTS (SELECT 1 FROM domain d WHERE d.owner = w.incarnation)
                 ORDER BY w.incarnation LIMIT ?2"
            ))
            .and_then(|mut query| {
                query
                    .query_map(params![after, limit], worker_row)
                    .and_then(Iterator::collect)
            })
            .map_err(db)
    }

    fn load_maintenance(&mut self) -> StoreResult<Vec<MaintenanceJobRow>> {
        self.deployment()?;
        self.tx
            .prepare(&format!(
                "SELECT {MAINTENANCE} FROM maintenance_job ORDER BY kind, scope"
            ))
            .and_then(|mut query| {
                query
                    .query_map([], maintenance_row)
                    .and_then(Iterator::collect)
            })
            .map_err(db)
    }

    fn load_events(&mut self, limit: u32) -> StoreResult<Vec<EventRow>> {
        self.tx
            .prepare(
                "SELECT run, task, epoch, kind, commit_id, at_ms FROM event_outbox ORDER BY seq LIMIT ?1",
            )
            .and_then(|mut query| {
                query
                    .query_map([limit], |r| {
                        Ok(EventRow {
                            run: r.get(0)?,
                            task: r.get(1)?,
                            epoch: r.get(2)?,
                            kind: word(r, 3, EventKind::parse)?,
                            commit: r.get(4)?,
                            at_ms: r.get(5)?,
                        })
                    })
                    .and_then(Iterator::collect)
            })
            .map_err(db)
    }

    fn load_capability(&mut self, revision: &str) -> StoreResult<Option<String>> {
        self.tx
            .query_row(
                "SELECT document FROM capability WHERE revision = ?1",
                [revision],
                |r| r.get(0),
            )
            .optional()
            .map_err(db)
    }

    fn load_policy(&mut self) -> StoreResult<Option<PolicyHead>> {
        let policy = self
            .tx
            .query_row(
                "SELECT generation, revision, document, published_at_ms FROM route_policy
                 ORDER BY generation DESC LIMIT 1",
                [],
                |r| {
                    Ok(PolicyRow {
                        generation: r.get(0)?,
                        revision: r.get(1)?,
                        document: r.get(2)?,
                        published_at_ms: r.get(3)?,
                    })
                },
            )
            .optional()
            .map_err(db)?;
        let Some(policy) = policy else {
            return Ok(None);
        };
        let groups = self
            .tx
            .prepare("SELECT policy, name, tasks, children FROM task_group WHERE policy = ?1 ORDER BY name")
            .and_then(|mut query| {
                query
                    .query_map([policy.generation], |r| {
                        Ok(TaskGroupRow {
                            policy: r.get(0)?,
                            name: r.get(1)?,
                            tasks: r.get(2)?,
                            children: r.get(3)?,
                        })
                    })
                    .and_then(Iterator::collect)
            })
            .map_err(db)?;
        Ok(Some(PolicyHead { policy, groups }))
    }

    fn load_domains(&mut self) -> StoreResult<Vec<DomainRow>> {
        self.tx
            .prepare("SELECT name, generation, owner, changed_at_ms FROM domain ORDER BY name")
            .and_then(|mut query| {
                query
                    .query_map([], |r| {
                        Ok(DomainRow {
                            name: r.get(0)?,
                            generation: r.get(1)?,
                            owner: r.get(2)?,
                            changed_at_ms: r.get(3)?,
                        })
                    })
                    .and_then(Iterator::collect)
            })
            .map_err(db)
    }

    fn load_binding(&mut self, run: &str, task: &str) -> StoreResult<Option<BindingRow>> {
        self.tx
            .query_row(
                "SELECT run, task, source_run, commit_id FROM binding WHERE run = ?1 AND task = ?2",
                [run, task],
                |r| {
                    Ok(BindingRow {
                        run: r.get(0)?,
                        task: r.get(1)?,
                        source_run: r.get(2)?,
                        commit: r.get(3)?,
                    })
                },
            )
            .optional()
            .map_err(db)
    }

    fn load_run_link(&mut self, run: &str) -> StoreResult<Option<RunLinkRow>> {
        self.tx
            .query_row(
                "SELECT run, parent, request, decision FROM run_link WHERE run = ?1",
                [run],
                |r| {
                    Ok(RunLinkRow {
                        run: r.get(0)?,
                        parent: r.get(1)?,
                        request: r.get(2)?,
                        decision: r.get(3)?,
                    })
                },
            )
            .optional()
            .map_err(db)
    }

    fn load_expansions(&mut self, run: &str) -> StoreResult<Vec<ExpansionRow>> {
        self.tx
            .prepare(
                "SELECT run, producer, template, commit_id, children, manifest, sealed_at_ms
                 FROM expansion WHERE run = ?1 ORDER BY producer",
            )
            .and_then(|mut query| {
                query
                    .query_map([run], |r| {
                        Ok(ExpansionRow {
                            run: r.get(0)?,
                            producer: r.get(1)?,
                            template: r.get(2)?,
                            commit: r.get(3)?,
                            children: r.get(4)?,
                            manifest: r.get(5)?,
                            sealed_at_ms: r.get(6)?,
                        })
                    })
                    .and_then(Iterator::collect)
            })
            .map_err(db)
    }

    fn load_plan(&mut self, revision: &str) -> StoreResult<Option<Vec<u8>>> {
        self.tx
            .query_row(
                "SELECT document FROM plan WHERE revision = ?1",
                [revision],
                |r| r.get(0),
            )
            .optional()
            .map_err(db)
    }

    fn load_run_summary(&mut self, run: &str) -> StoreResult<Option<RunSummary>> {
        let Some(row) = self.run(run)? else {
            return Ok(None);
        };
        let mut states: Vec<(InvocationState, i64)> = self
            .tx
            .prepare("SELECT state, count(*) FROM invocation WHERE run = ?1 GROUP BY state")
            .and_then(|mut query| {
                query
                    .query_map([run], |r| {
                        Ok((word(r, 0, InvocationState::parse)?, r.get(1)?))
                    })
                    .and_then(Iterator::collect)
            })
            .map_err(db)?;
        states.sort_unstable();
        let failed_hooks = self
            .tx
            .query_row(
                &format!(
                    "SELECT count(*) FROM invocation i WHERE i.run = ?1 AND {}",
                    TriggerRule::FAILED_HOOK_SQL
                ),
                [run],
                |r| r.get(0),
            )
            .map_err(db)?;
        Ok(Some(RunSummary {
            run: row,
            states,
            failed_hooks,
        }))
    }

    fn load_project(&mut self) -> StoreResult<ProjectState> {
        let head = self
            .tx
            .prepare(&format!(
                "SELECT {PROJECT_REVISION} FROM project_revision ORDER BY generation DESC LIMIT 1"
            ))
            .and_then(|mut query| query.query_row([], project_revision_row).optional())
            .map_err(db)?
            .map(|row| ProjectRevisionRow {
                document: String::new(),
                ..row
            });
        let flows = self
            .tx
            .prepare(&format!("SELECT {FLOW} FROM flow ORDER BY name"))
            .and_then(|mut query| query.query_map([], flow_row).and_then(Iterator::collect))
            .map_err(db)?;
        let resources = self
            .tx
            .prepare(&format!(
                "SELECT {RESOURCE} FROM resource ORDER BY kind, name"
            ))
            .and_then(|mut query| {
                query
                    .query_map([], resource_row)
                    .and_then(Iterator::collect)
            })
            .map_err(db)?;
        Ok(ProjectState {
            head,
            flows,
            resources,
        })
    }

    fn load_project_revision(
        &mut self,
        plan_digest: &str,
    ) -> StoreResult<Option<ProjectRevisionRow>> {
        self.tx
            .prepare(&format!(
                "SELECT {PROJECT_REVISION} FROM project_revision WHERE plan_digest = ?1"
            ))
            .and_then(|mut query| {
                query
                    .query_row([plan_digest], project_revision_row)
                    .optional()
            })
            .map_err(db)
    }

    fn load_flow(&mut self, name: &str) -> StoreResult<Option<FlowRow>> {
        self.tx
            .prepare(&format!("SELECT {FLOW} FROM flow WHERE name = ?1"))
            .and_then(|mut query| query.query_row([name], flow_row).optional())
            .map_err(db)
    }

    fn load_resource(
        &mut self,
        kind: ResourceKind,
        name: &str,
    ) -> StoreResult<Option<ResourceRow>> {
        self.tx
            .prepare(&format!(
                "SELECT {RESOURCE} FROM resource WHERE kind = ?1 AND name = ?2"
            ))
            .and_then(|mut query| {
                query
                    .query_row(params![kind.as_str(), name], resource_row)
                    .optional()
            })
            .map_err(db)
    }

    fn load_flow_usage(&mut self, flow: &str) -> StoreResult<FlowUsage> {
        self.tx
            .query_row(
                "SELECT
                   (SELECT count(*) FROM run r WHERE r.flow = ?1 AND (NOT r.sealed OR EXISTS (
                     SELECT 1 FROM invocation i WHERE i.run = r.run AND i.state NOT IN
                     ('succeeded', 'failed', 'skipped', 'upstream_failed', 'cancelled')))),
                   (SELECT count(*) FROM hold h JOIN run r ON r.run = h.run
                     WHERE r.flow = ?1 AND h.state = 'open'),
                   (SELECT count(*) FROM once_admission o JOIN run r ON r.run = o.run
                     WHERE r.flow = ?1 AND o.state = 'admitted'),
                   (SELECT count(*) FROM invocation i JOIN run r ON r.run = i.run
                     WHERE r.flow = ?1 AND i.state = 'ready' AND i.gate <> '{}')",
                [flow],
                |r| {
                    Ok(FlowUsage {
                        unfinished_runs: r.get(0)?,
                        open_holds: r.get(1)?,
                        once_admissions: r.get(2)?,
                        gate_waiting: r.get(3)?,
                    })
                },
            )
            .map_err(db)
    }

    // A write transaction is `BEGIN IMMEDIATE`: it already excludes every
    // other writer, so no anchor is taken.
    fn load_run_admission(
        &mut self,
        flow: &str,
        run: Option<&RunRow>,
        _wait: bool,
    ) -> StoreResult<Option<RunAdmission>> {
        let (name, created_at_ms) = match run {
            Some(row) => (Some(row.run.as_str()), row.created_at_ms),
            None => (None, 0),
        };
        let ahead: i64 = self
            .tx
            .query_row(
                "SELECT count(*) FROM run r WHERE r.flow = ?1
                   AND (?2 IS NULL OR (r.run <> ?2 AND (r.created_at_ms < ?3
                        OR (r.created_at_ms = ?3 AND r.run < ?2)
                        OR EXISTS (SELECT 1 FROM attempt a WHERE a.run = r.run))))
                   AND ((NOT r.sealed AND r.cancel_requested_at_ms IS NULL) OR EXISTS (
                     SELECT 1 FROM invocation i WHERE i.run = r.run AND i.state NOT IN
                     ('succeeded', 'failed', 'skipped', 'upstream_failed', 'cancelled')))",
                rusqlite::params![flow, name, created_at_ms],
                |r| r.get(0),
            )
            .map_err(db)?;
        let started = match name {
            Some(name) => self
                .tx
                .query_row(
                    "SELECT EXISTS (SELECT 1 FROM attempt WHERE run = ?1)",
                    [name],
                    |r| r.get(0),
                )
                .map_err(db)?,
            None => false,
        };
        Ok(Some(RunAdmission { ahead, started }))
    }

    fn load_tombstone(&mut self, run: &str) -> StoreResult<Option<RunTombstoneRow>> {
        retention::tombstone(&mut self.session(), run)
    }

    fn load_history_runs_pin(
        &mut self,
        batch: &str,
    ) -> StoreResult<Option<flow_store_api::history::HistoryRunsPin>> {
        flow_store_api::history::runs_pin(&mut self.session(), batch)
    }

    fn load_tombstones(
        &mut self,
        after: Option<&str>,
        state: Option<TombstoneState>,
        limit: u32,
    ) -> StoreResult<Vec<RunTombstoneRow>> {
        retention::tombstones(&mut self.session(), after, state, limit)
    }

    fn load_retention_facts(
        &mut self,
        after: Option<&str>,
        only: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<RetentionFacts>> {
        self.deployment()?;
        retention::facts(&mut self.session(), after, only, limit)
    }

    fn load_newest_terminal(
        &mut self,
        flow: Option<&str>,
        revision: &str,
        limit: u32,
    ) -> StoreResult<Vec<String>> {
        retention::newest_terminal(&mut self.session(), flow, revision, limit)
    }

    fn load_run_extent(&mut self, run: &str) -> StoreResult<Vec<(RunTable, i64)>> {
        retention::extent(&mut self.session(), run)
    }

    fn load_pin(&mut self, kind: PinKind, name: &str) -> StoreResult<Option<RetentionPinRow>> {
        retention::pin(&mut self.session(), kind, name)
    }

    fn load_run_values(&mut self, run: &str) -> StoreResult<Vec<RunValue>> {
        values::run_values(&mut self.session(), run)
    }

    fn load_condemned(
        &mut self,
        store: &str,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<CondemnedRow>> {
        values::condemned(&mut self.session(), store, after, limit)
    }

    fn load_condemned_object(
        &mut self,
        store: &str,
        digest: &str,
    ) -> StoreResult<Option<CondemnedRow>> {
        values::condemned_object(&mut self.session(), store, digest)
    }

    fn load_referenced(&mut self, store: &str, digests: &[String]) -> StoreResult<Vec<String>> {
        values::referenced(&mut self.session(), store, digests)
    }

    fn load_plan_candidates(
        &mut self,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<PlanCandidate>> {
        values::plan_candidates(&mut self.session(), after, limit)
    }

    fn load_flow_revisions(&mut self, flow: &str, limit: u32) -> StoreResult<Vec<String>> {
        values::flow_revisions(&mut self.session(), flow, limit)
    }

    // The writer lock of `BEGIN IMMEDIATE` is every row lock automation's
    // loads name.
    fn load_automation(&mut self, name: &str) -> StoreResult<Option<AutomationRow>> {
        automation::automation(&mut self.session(), name, false)
    }

    fn load_due_automations(
        &mut self,
        kinds: &[AutomationKind],
        limit: u32,
    ) -> StoreResult<Vec<AutomationRow>> {
        automation::due(&mut self.session(), kinds, limit, false)
    }

    fn load_automations(
        &mut self,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<AutomationRow>> {
        automation::automations(&mut self.session(), after, limit)
    }

    fn load_pending_requests(&mut self, limit: u32) -> StoreResult<Vec<AutomationRequestRow>> {
        automation::pending(&mut self.session(), limit)
    }

    fn load_request(
        &mut self,
        automation: &str,
        key: &str,
    ) -> StoreResult<Option<AutomationRequestRow>> {
        automation::request(&mut self.session(), automation, key, false)
    }

    fn load_open_requests(
        &mut self,
        automation: &str,
        limit: u32,
    ) -> StoreResult<Vec<AutomationRequestRow>> {
        automation::open(&mut self.session(), automation, limit, false)
    }

    fn load_requests(
        &mut self,
        automation: &str,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<AutomationRequestRow>> {
        automation::requests(&mut self.session(), automation, after, limit)
    }

    fn load_evaluations(
        &mut self,
        automation: &str,
        after: Option<i64>,
        limit: u32,
    ) -> StoreResult<Vec<AutomationEvaluationRow>> {
        automation::evaluations(&mut self.session(), automation, after, limit)
    }

    fn load_members(
        &mut self,
        automation: &str,
        after: Option<i64>,
        limit: u32,
    ) -> StoreResult<Vec<AutomationMemberRow>> {
        automation::members(&mut self.session(), automation, after, limit)
    }

    fn load_finished_runs(
        &mut self,
        flow: &str,
        automation: &str,
        created_from_ms: i64,
        outcomes: &[RunOutcome],
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<FinishedRun>> {
        automation::finished_runs(
            &mut self.session(),
            flow,
            automation,
            created_from_ms,
            outcomes,
            after,
            limit,
        )
    }

    fn load_latest_materialization(
        &mut self,
        asset: &str,
    ) -> StoreResult<Option<MaterializationRow>> {
        automation::latest_materialization(&mut self.session(), asset)
    }
    // Partitions and ordering.

    fn load_partition_domain(
        &mut self,
        name: &str,
    ) -> StoreResult<Option<flow_store_api::partitions::PartitionDomainRow>> {
        flow_store_api::partitions::domain(&mut self.session(), name, false)
    }

    fn load_partition_domains(
        &mut self,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<flow_store_api::partitions::PartitionDomainRow>> {
        flow_store_api::partitions::domains(&mut self.session(), after, limit)
    }

    fn load_partition_domain_revision(
        &mut self,
        domain: &str,
        at_or_before: i64,
    ) -> StoreResult<Option<flow_store_api::partitions::DomainRevisionRow>> {
        flow_store_api::partitions::domain_revision(&mut self.session(), domain, at_or_before)
    }

    fn load_partition_members(
        &mut self,
        domain: &str,
        revision: i64,
        after_ordinal: Option<i64>,
        limit: u32,
    ) -> StoreResult<Vec<flow_store_api::partitions::PartitionMemberRow>> {
        flow_store_api::partitions::members(
            &mut self.session(),
            domain,
            revision,
            after_ordinal,
            limit,
        )
    }

    fn load_partition_member(
        &mut self,
        domain: &str,
        key: &str,
    ) -> StoreResult<Option<flow_store_api::partitions::PartitionMemberRow>> {
        flow_store_api::partitions::member(&mut self.session(), domain, key)
    }

    fn load_partition_member_at(
        &mut self,
        domain: &str,
        key: &str,
        revision: i64,
    ) -> StoreResult<Option<flow_store_api::partitions::PartitionMemberRow>> {
        flow_store_api::partitions::member_at(&mut self.session(), domain, key, revision)
    }

    fn load_partition_members_last(
        &mut self,
        domain: &str,
        revision: i64,
        limit: u32,
    ) -> StoreResult<Vec<flow_store_api::partitions::PartitionMemberRow>> {
        flow_store_api::partitions::members_last(&mut self.session(), domain, revision, limit)
    }

    fn load_partition_member_revision(&mut self, domain: &str) -> StoreResult<Option<i64>> {
        flow_store_api::partitions::member_revision(&mut self.session(), domain)
    }

    fn load_partition_max_ordinal(&mut self, domain: &str) -> StoreResult<Option<i64>> {
        flow_store_api::partitions::max_ordinal(&mut self.session(), domain)
    }

    fn load_asset_partition(
        &mut self,
        asset: &str,
    ) -> StoreResult<Option<flow_store_api::partitions::AssetPartitionRow>> {
        flow_store_api::partitions::asset_partition(&mut self.session(), asset)
    }

    fn load_asset_partitions(
        &mut self,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<flow_store_api::partitions::AssetPartitionRow>> {
        flow_store_api::partitions::asset_partitions(&mut self.session(), after, limit)
    }

    fn load_run_partitions(
        &mut self,
        run: &str,
    ) -> StoreResult<Vec<flow_store_api::partitions::RunPartitionRow>> {
        flow_store_api::partitions::run_partitions(&mut self.session(), run)
    }

    fn load_open_run_partitions(
        &mut self,
        domain: &str,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<flow_store_api::partitions::RunPartitionRow>> {
        flow_store_api::partitions::open_run_partitions(&mut self.session(), domain, after, limit)
    }

    fn load_asset_inputs(
        &mut self,
        run: &str,
        task: Option<&str>,
    ) -> StoreResult<Vec<flow_store_api::partitions::AssetInputRow>> {
        flow_store_api::partitions::asset_inputs(&mut self.session(), run, task)
    }

    fn load_slice_records(
        &mut self,
        asset: &str,
        keys: &[String],
    ) -> StoreResult<Vec<MaterializationRow>> {
        flow_store_api::partitions::slice_records(&mut self.session(), asset, keys)
    }

    fn load_slice_range(
        &mut self,
        asset: &str,
        from_order: i64,
        to_order: i64,
        after: Option<(i64, &str)>,
        limit: u32,
    ) -> StoreResult<Vec<MaterializationRow>> {
        flow_store_api::partitions::slice_range(
            &mut self.session(),
            asset,
            from_order,
            to_order,
            after,
            limit,
        )
    }

    fn load_unrequested_materializations(
        &mut self,
        automation: &str,
        asset: &str,
        from_ms: i64,
        limit: u32,
    ) -> StoreResult<Vec<MaterializationRow>> {
        flow_store_api::partitions::unrequested_materializations(
            &mut self.session(),
            automation,
            asset,
            from_ms,
            limit,
        )
    }

    fn load_slice_mismatches(&mut self, limit: u32) -> StoreResult<Vec<String>> {
        flow_store_api::partitions::slice_mismatches(&mut self.session(), limit)
    }

    fn load_evaluation_export(
        &mut self,
        automation: &str,
    ) -> StoreResult<Option<flow_store_api::partitions::EvaluationExport>> {
        flow_store_api::partitions::evaluation_export(&mut self.session(), automation)
    }

    fn load_evaluation_batch(
        &mut self,
        batch: &str,
    ) -> StoreResult<Option<flow_store_api::partitions::EvaluationBatchRow>> {
        flow_store_api::partitions::evaluation_batch(&mut self.session(), batch)
    }

    fn load_open_evaluation_batches(
        &mut self,
        limit: u32,
    ) -> StoreResult<Vec<flow_store_api::partitions::EvaluationBatchRow>> {
        flow_store_api::partitions::open_evaluation_batches(&mut self.session(), limit)
    }

    fn load_gate(
        &mut self,
        query: &flow_store_api::orders::GateQuery,
    ) -> StoreResult<flow_store_api::orders::GateContext> {
        flow_store_api::orders::gate(&mut self.session(), query)
    }

    fn load_order_stream(
        &mut self,
        stream: &str,
    ) -> StoreResult<Option<flow_store_api::orders::OrderStreamRow>> {
        flow_store_api::orders::stream(&mut self.session(), stream)
    }

    fn load_order_streams(
        &mut self,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<flow_store_api::orders::OrderStreamRow>> {
        flow_store_api::orders::streams(&mut self.session(), after, limit)
    }

    fn load_order_stream_names(
        &mut self,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<String>> {
        flow_store_api::orders::stream_names(&mut self.session(), after, limit)
    }

    fn load_order_units(
        &mut self,
        stream: &str,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<flow_store_api::orders::OrderUnitRow>> {
        flow_store_api::orders::units(&mut self.session(), stream, after, limit)
    }

    fn load_order_latest(
        &mut self,
        stream: &str,
    ) -> StoreResult<Option<flow_store_api::orders::OrderUnitRow>> {
        flow_store_api::orders::latest(&mut self.session(), stream)
    }

    fn load_order_occupants(
        &mut self,
        stream: &str,
        after: Option<(&str, &str, &str)>,
        limit: u32,
    ) -> StoreResult<Vec<flow_store_api::orders::OrderOccupant>> {
        flow_store_api::orders::occupants(&mut self.session(), stream, after, limit)
    }

    fn lock_order_unit(
        &mut self,
        stream: &str,
        position: &str,
    ) -> StoreResult<Option<flow_store_api::orders::OrderUnitRow>> {
        flow_store_api::orders::unit_locked(&mut self.session(), stream, position)
    }

    fn load_order_marks(
        &mut self,
        stream: &str,
    ) -> StoreResult<Vec<flow_store_api::orders::OrderMarkRow>> {
        flow_store_api::orders::marks(&mut self.session(), stream)
    }

    fn load_order_members(
        &mut self,
        run: &str,
        task: Option<&str>,
    ) -> StoreResult<Vec<flow_store_api::orders::OrderMemberRow>> {
        flow_store_api::orders::members(&mut self.session(), run, task)
    }

    fn load_order_decisions(
        &mut self,
        run: &str,
        task: Option<&str>,
    ) -> StoreResult<Vec<flow_store_api::orders::OrderDecisionRow>> {
        flow_store_api::orders::decisions(&mut self.session(), run, task)
    }

    fn load_source(
        &mut self,
        name: &str,
        lock: bool,
    ) -> StoreResult<Option<flow_store_api::sources::SourceRow>> {
        flow_store_api::sources::source(&mut self.session(), name, lock)
    }

    fn load_sources(
        &mut self,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<flow_store_api::sources::SourceRow>> {
        flow_store_api::sources::sources(&mut self.session(), after, limit)
    }

    fn load_source_polls(
        &mut self,
        source: &str,
        before: Option<i64>,
        limit: u32,
    ) -> StoreResult<Vec<flow_store_api::sources::SourcePollRow>> {
        flow_store_api::sources::polls(&mut self.session(), source, before, limit)
    }

    fn load_source_poll(
        &mut self,
        commit: &str,
    ) -> StoreResult<Option<flow_store_api::sources::SourcePollRow>> {
        flow_store_api::sources::poll_by_commit(&mut self.session(), commit)
    }

    fn load_observed_schema(
        &mut self,
        digest: &str,
    ) -> StoreResult<Option<flow_store_api::ObservedSchemaRow>> {
        flow_store_api::sources::observed_schema(&mut self.session(), digest)
    }

    fn load_limits(&mut self) -> StoreResult<Vec<flow_store_api::limits::LimitRow>> {
        flow_store_api::limits::limits(&mut self.session())
    }

    fn load_limit(&mut self, name: &str) -> StoreResult<Option<flow_store_api::limits::LimitRow>> {
        flow_store_api::limits::limit(&mut self.session(), name)
    }

    fn lock_consumer(&mut self, _name: &str, _wait: bool) -> StoreResult<bool> {
        // `BEGIN IMMEDIATE` already serialises every writer.
        Ok(true)
    }

    fn load_consumer(
        &mut self,
        name: &str,
    ) -> StoreResult<Option<flow_store_api::consumers::ConsumerRow>> {
        flow_store_api::consumers::consumer(&mut self.session(), name)
    }

    fn load_consumers(
        &mut self,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<flow_store_api::consumers::ConsumerRow>> {
        flow_store_api::consumers::consumers(&mut self.session(), after, limit)
    }

    fn load_pending(
        &mut self,
        consumer: &str,
        limit: u32,
    ) -> StoreResult<Vec<flow_store_api::consumers::Pending>> {
        flow_store_api::consumers::pending(&mut self.session(), consumer, limit)
    }

    fn load_applications(
        &mut self,
        consumer: &str,
        generation: i64,
        owner: Option<(&str, &str)>,
        limit: u32,
    ) -> StoreResult<Vec<flow_store_api::consumers::ApplicationRow>> {
        flow_store_api::consumers::applications(
            &mut self.session(),
            consumer,
            generation,
            owner,
            limit,
        )
    }

    fn load_owned_applications(
        &mut self,
        run: &str,
        task: Option<&str>,
    ) -> StoreResult<Vec<flow_store_api::consumers::ApplicationRow>> {
        flow_store_api::consumers::owned(&mut self.session(), run, task)
    }

    fn load_consumer_holders(
        &mut self,
        consumer: &str,
        generation: i64,
        run: &str,
        task: &str,
        most: u32,
    ) -> StoreResult<Vec<flow_store_api::consumers::ApplicationRow>> {
        flow_store_api::consumers::holders(
            &mut self.session(),
            consumer,
            generation,
            run,
            task,
            most,
        )
    }

    fn load_consumer_counts(
        &mut self,
        consumer: &str,
    ) -> StoreResult<flow_store_api::consumers::ConsumerCounts> {
        flow_store_api::consumers::counts(&mut self.session(), consumer)
    }

    fn load_limit_slots(
        &mut self,
        names: &[String],
        run: &str,
        task: &str,
        wait: bool,
    ) -> StoreResult<flow_store_api::limits::LimitSlots> {
        flow_store_api::limits::slots(&mut self.session(), names, run, task, wait, false)
    }

    fn load_limit_reservations(
        &mut self,
        run: &str,
        task: &str,
    ) -> StoreResult<Vec<flow_store_api::limits::LimitReservationRow>> {
        flow_store_api::limits::reservations_of(&mut self.session(), run, task)
    }

    fn load_limit_holders(
        &mut self,
        limit: &str,
        most: u32,
    ) -> StoreResult<Vec<flow_store_api::limits::LimitReservationRow>> {
        flow_store_api::limits::holders(&mut self.session(), limit, most)
    }

    fn load_limit_waiters(
        &mut self,
        limit: &str,
        most: u32,
    ) -> StoreResult<Vec<flow_store_api::limits::LimitWaiter>> {
        flow_store_api::limits::waiters(&mut self.session(), limit, most)
    }

    fn load_limit_usage(&mut self, limit: &str) -> StoreResult<flow_store_api::limits::LimitUsage> {
        flow_store_api::limits::usage(&mut self.session(), limit)
    }

    fn load_limit_throttles(
        &mut self,
        run: &str,
        task: &str,
        epoch: i64,
    ) -> StoreResult<flow_store_api::limits::LimitThrottles> {
        flow_store_api::limits::throttles(&mut self.session(), run, task, epoch)
    }

    fn load_run_throttles(
        &mut self,
        run: &str,
    ) -> StoreResult<Vec<flow_store_api::limits::TaskThrottles>> {
        flow_store_api::limits::run_throttles(&mut self.session(), run)
    }

    fn load_limit_waits(
        &mut self,
        run: &str,
        task: &str,
    ) -> StoreResult<Vec<flow_store_api::limits::LimitWaiterRow>> {
        flow_store_api::limits::waits(&mut self.session(), run, task)
    }

    fn apply(&mut self, mutations: Vec<Mutation>) -> StoreResult<()> {
        if self.intent != Intent::Write {
            return Err(StoreError::Conflict("apply in a read transaction".into()));
        }
        for mutation in mutations {
            self.apply_one(mutation)?;
        }
        Ok(())
    }

    fn commit(self) -> StoreResult<CommitOutcome> {
        match self.tx {
            // A failed COMMIT does not say whether the transaction is durable.
            tx @ Scope::Own(_) => Ok(match tx.commit() {
                Ok(()) => CommitOutcome::Committed,
                Err(_) => CommitOutcome::Unknown,
            }),
            // A savepoint that could not be released was rolled back.
            tx @ Scope::Grouped(_) => tx.commit().map(|()| CommitOutcome::Committed).map_err(db),
        }
    }
}

impl SqliteTx<'_> {
    /// Run one write and require that it changed exactly one row.
    fn one(&self, what: &str, sql: &str, values: &[&dyn rusqlite::ToSql]) -> StoreResult<()> {
        let changed = self
            .tx
            .prepare(sql)
            .and_then(|mut statement| statement.execute(values))
            .map_err(db)?;
        if changed == 1 {
            Ok(())
        } else {
            Err(StoreError::Conflict(what.to_owned()))
        }
    }

    fn apply_one(&self, mutation: Mutation) -> StoreResult<()> {
        match mutation {
            Mutation::SetDeployment {
                expect_incarnation,
                incarnation,
                active,
            } => self.one(
                "deployment incarnation changed",
                "UPDATE deployment SET incarnation = ?2, active = ?3 WHERE singleton = 1 AND incarnation = ?1",
                params![expect_incarnation, incarnation, active],
            ),
            Mutation::InsertIncarnation { incarnation, at_ms } => self.one(
                "incarnation",
                "INSERT INTO deployment_incarnation (incarnation, activated_at_ms) VALUES (?1, ?2)",
                params![incarnation, at_ms],
            ),
            Mutation::InsertPlan { revision, document } => {
                let stored: Option<Vec<u8>> = self
                    .tx
                    .query_row("SELECT document FROM \"plan\" WHERE revision = ?1", [&revision], |r| r.get(0))
                    .optional()
                    .map_err(db)?;
                match stored {
                    Some(stored) if stored == document => Ok(()),
                    Some(_) => Err(StoreError::Conflict("plan revision holds another document".into())),
                    None => self.one(
                        "plan",
                        "INSERT INTO \"plan\" (revision, document) VALUES (?1, ?2)",
                        params![revision, document],
                    ),
                }
            }
            Mutation::InsertRun(row) => self.one(
                "run",
                &format!(
                    "INSERT INTO run ({RUN}) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)"
                ),
                params![
                    row.run,
                    row.revision,
                    row.parameters,
                    row.created_at_ms,
                    row.deadline_at_ms,
                    row.max_running,
                    row.tasks,
                    row.sealed,
                    row.cancel_requested_at_ms,
                    row.flow,
                    row.context
                ],
            ),
            Mutation::SealRun { run } => self.one(
                "run missing or sealed",
                "UPDATE run SET sealed = 1 WHERE run = ?1 AND sealed = 0",
                params![run],
            ),
            Mutation::RequestRunCancel { run, at_ms } => self.one(
                "run missing or already cancelled",
                "UPDATE run SET cancel_requested_at_ms = ?2 WHERE run = ?1 AND cancel_requested_at_ms IS NULL",
                params![run, at_ms],
            ),
            Mutation::InsertInvocation(row) => self.one(
                "invocation",
                "INSERT INTO invocation (run, revision, task, state, epoch, retries_used, not_before_ms,
                    deadline_at_ms, attempt_timeout_ms, definition, inputs, output_contract, output_slots,
                    loss_policy, queue, trigger_rule, retry, failure, cancel_requested, writes, once,
                    placement, checkpoint, assets, gate, predecessors_open, predecessors_succeeded,
                    predecessors_failed, predecessors_skipped, predecessors_ordering)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?19,
                    ?20, ?21, ?22, ?23, ?24, ?25, 0, 0, 0, 0, 0)",
                params![
                    row.id.run,
                    row.id.revision,
                    row.id.task,
                    row.state.as_str(),
                    row.epoch,
                    row.retries_used,
                    row.not_before_ms,
                    row.deadline_at_ms,
                    row.attempt_timeout_ms,
                    row.definition,
                    row.inputs,
                    row.output_contract,
                    row.output_slots,
                    loss_policy_str(row.loss_policy),
                    row.queue,
                    row.trigger_rule.as_str(),
                    row.retry,
                    row.failure,
                    row.cancel_requested,
                    row.writes,
                    row.once,
                    row.placement,
                    row.checkpoint,
                    row.assets,
                    row.gate
                ],
            ),
            Mutation::InsertEdge(row) => self.one(
                "edge",
                "INSERT INTO edge (run, task, predecessor, kind, slot, parameter, optional, binding,
                    seen)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                params![
                    row.run,
                    row.task,
                    row.predecessor,
                    row.kind.as_str(),
                    row.slot,
                    row.parameter,
                    row.optional,
                    row.binding,
                    row.seen.as_str()
                ],
            ),
            Mutation::CountPredecessors {
                run,
                task,
                expect,
                counts,
                seen,
            } => {
                self.one(
                    "predecessor counts changed",
                    "UPDATE invocation SET predecessors_open = ?8, predecessors_succeeded = ?9,
                        predecessors_failed = ?10, predecessors_skipped = ?11,
                        predecessors_ordering = ?12
                     WHERE (run, task) = (?1, ?2) AND predecessors_open = ?3
                       AND predecessors_succeeded = ?4 AND predecessors_failed = ?5
                       AND predecessors_skipped = ?6 AND predecessors_ordering = ?7",
                    params![
                        run,
                        task,
                        expect.open,
                        expect.succeeded,
                        expect.failed,
                        expect.skipped,
                        expect.ordering,
                        counts.open,
                        counts.succeeded,
                        counts.failed,
                        counts.skipped,
                        counts.ordering
                    ],
                )?;
                for (predecessor, outcome) in seen {
                    self.one(
                        "counted edge missing",
                        "UPDATE edge SET seen = ?4
                         WHERE (run, task, predecessor, binding) = (?1, ?2, ?3, 0)",
                        params![run, task, predecessor, outcome.as_str()],
                    )?;
                }
                Ok(())
            }
            Mutation::InsertWorker(row) => self.one(
                "worker",
                "INSERT INTO worker (incarnation, deployment_incarnation, logical_id, host,
                    registered_at_ms, capability_revision, drain_requested_at_ms, last_seen_at_ms,
                    named, exited_at_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
                params![
                    row.incarnation,
                    row.deployment_incarnation,
                    row.logical_id,
                    row.host,
                    row.registered_at_ms,
                    row.capability_revision,
                    row.drain_requested_at_ms,
                    row.last_seen_at_ms,
                    row.named,
                    row.exited_at_ms
                ],
            ),
            Mutation::InsertCapability(row) => {
                let stored: Option<String> = self
                    .tx
                    .query_row(
                        "SELECT document FROM capability WHERE revision = ?1",
                        [&row.revision],
                        |r| r.get(0),
                    )
                    .optional()
                    .map_err(db)?;
                match stored {
                    Some(stored) if stored == row.document => Ok(()),
                    Some(_) => Err(StoreError::Conflict(
                        "capability revision holds another document".into(),
                    )),
                    None => self.one(
                        "capability",
                        "INSERT INTO capability (revision, document) VALUES (?1, ?2)",
                        params![row.revision, row.document],
                    ),
                }
            }
            Mutation::SetWorkerCapability {
                incarnation,
                expect_revision,
                revision,
            } => self.one(
                "worker capability changed",
                "UPDATE worker SET capability_revision = ?3
                 WHERE incarnation = ?1 AND capability_revision = ?2",
                params![incarnation, expect_revision, revision],
            ),
            Mutation::InsertPolicy(row) => self.one(
                "route policy generation",
                "INSERT INTO route_policy (generation, revision, document, published_at_ms)
                 VALUES (?1, ?2, ?3, ?4)",
                params![row.generation, row.revision, row.document, row.published_at_ms],
            ),
            Mutation::InsertTaskGroup(row) => self.one(
                "task group",
                "INSERT INTO task_group (policy, name, tasks, children) VALUES (?1, ?2, ?3, ?4)",
                params![row.policy, row.name, row.tasks, row.children],
            ),
            Mutation::PutDomain {
                expect_generation: None,
                row,
            } => self.one(
                "domain",
                "INSERT INTO domain (name, generation, owner, changed_at_ms) VALUES (?1, ?2, ?3, ?4)",
                params![row.name, row.generation, row.owner, row.changed_at_ms],
            ),
            Mutation::PutDomain {
                expect_generation: Some(expected),
                row,
            } => self.one(
                "domain generation changed",
                "UPDATE domain SET generation = ?3, owner = ?4, changed_at_ms = ?5
                 WHERE name = ?1 AND generation = ?2",
                params![row.name, expected, row.generation, row.owner, row.changed_at_ms],
            ),
            Mutation::InsertDomainGeneration(row) => self.one(
                "domain generation",
                "INSERT INTO domain_generation (name, generation, owner, changed_at_ms)
                 VALUES (?1, ?2, ?3, ?4)",
                params![row.name, row.generation, row.owner, row.changed_at_ms],
            ),
            Mutation::DrainWorker { incarnation, at_ms } => self.one(
                "worker missing or already draining",
                "UPDATE worker SET drain_requested_at_ms = ?2
                 WHERE incarnation = ?1 AND drain_requested_at_ms IS NULL",
                params![incarnation, at_ms],
            ),
            Mutation::ExitWorker { incarnation, at_ms } => self
                .tx
                .execute(
                    "UPDATE worker SET exited_at_ms = ?2
                     WHERE incarnation = ?1 AND exited_at_ms IS NULL",
                    params![incarnation, at_ms],
                )
                .map(drop)
                .map_err(db),
            Mutation::TouchWorker { incarnation, at_ms } => self
                .tx
                .execute(
                    "UPDATE worker SET last_seen_at_ms = ?2
                     WHERE incarnation = ?1 AND last_seen_at_ms < ?2",
                    params![incarnation, at_ms],
                )
                .map(drop)
                .map_err(db),
            Mutation::DeleteWorker { incarnation } => self.one(
                "worker missing",
                "DELETE FROM worker WHERE incarnation = ?1",
                params![incarnation],
            ),
            Mutation::UpdateMaintenanceJob { expect_epoch, row } => self.one(
                "maintenance job changed",
                "UPDATE maintenance_job SET state = ?4, epoch = ?5, owner_incarnation = ?6,
                    lease_until_ms = ?7, due_at_ms = ?8, \"cursor\" = ?9, last_success_at_ms = ?10,
                    last_items = ?11, total_items = ?12, last_error = ?13, changed_at_ms = ?14
                 WHERE kind = ?1 AND scope = ?2 AND epoch = ?3",
                params![
                    row.kind.as_str(),
                    row.scope,
                    expect_epoch,
                    row.state.as_str(),
                    row.epoch,
                    row.owner,
                    row.lease_until_ms,
                    row.due_at_ms,
                    row.cursor,
                    row.last_success_at_ms,
                    row.last_items,
                    row.total_items,
                    row.last_error,
                    row.changed_at_ms
                ],
            ),
            Mutation::UpdateInvocation {
                id,
                expect_state,
                expect_epoch,
                set,
            } => self.one(
                "invocation changed",
                "UPDATE invocation SET state = ?6, epoch = ?7, retries_used = ?8, not_before_ms = ?9,
                    failure = ?10, cancel_requested = ?11
                 WHERE (run, task, revision) = (?1, ?2, ?3) AND state = ?4 AND epoch = ?5",
                params![
                    id.run,
                    id.task,
                    id.revision,
                    expect_state.as_str(),
                    expect_epoch,
                    set.state.as_str(),
                    set.epoch,
                    set.retries_used,
                    set.not_before_ms,
                    set.failure,
                    set.cancel_requested
                ],
            ),
            Mutation::InsertAttempt(row) => self.one(
                "attempt",
                &format!(
                    "INSERT INTO attempt ({ATTEMPT})
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16)"
                ),
                params![
                    row.id,
                    row.invocation.run,
                    row.invocation.task,
                    row.epoch,
                    row.worker_incarnation,
                    row.deployment_incarnation,
                    row.state.as_str(),
                    row.lease_until_ms,
                    row.started_at_ms,
                    row.ended_at_ms,
                    row.commit,
                    row.status.map(outcome_status_str),
                    row.outcome,
                    row.failure_class,
                    row.report,
                    row.placement
                ],
            ),
            Mutation::UpdateAttempt {
                attempt,
                expect_state,
                set,
            } => self.one(
                "attempt changed",
                "UPDATE attempt SET state = ?3, lease_until_ms = ?4, ended_at_ms = ?5, commit_id = ?6,
                    status = ?7, outcome = ?8, failure_class = ?9, report = ?10
                 WHERE id = ?1 AND state = ?2",
                params![
                    attempt,
                    expect_state.as_str(),
                    set.state.as_str(),
                    set.lease_until_ms,
                    set.ended_at_ms,
                    set.commit,
                    set.status.map(outcome_status_str),
                    set.outcome,
                    set.failure_class,
                    set.report
                ],
            ),
            Mutation::InsertAcceptance(row) => self.one(
                "acceptance",
                "INSERT INTO acceptance (commit_id, run, task, epoch, attempt, status, outcome, accepted_at_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                params![
                    row.commit,
                    row.invocation.run,
                    row.invocation.task,
                    row.epoch,
                    row.attempt,
                    outcome_status_str(row.status),
                    row.outcome,
                    row.accepted_at_ms
                ],
            ),
            Mutation::InsertOutput(row) => self.one(
                "output",
                "INSERT INTO output
                   (commit_id, slot, codec_contract, representation, store, bytes, size, digest,
                    expired_at_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                params![
                    row.commit,
                    row.slot,
                    row.codec_contract,
                    row.representation.as_str(),
                    row.store,
                    row.bytes,
                    row.size,
                    row.digest,
                    row.expired_at_ms
                ],
            ),
            Mutation::InsertMaterialization(row) => self.one(
                "materialization",
                "INSERT INTO materialization
                   (commit_id, asset, partition_key, run, task, epoch, attempt, slot, size, digest,
                    accepted_at_ms, coverage, order_key)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)",
                params![
                    row.commit,
                    row.asset,
                    row.partition.as_deref().unwrap_or(""),
                    row.run,
                    row.task,
                    row.epoch,
                    row.attempt,
                    row.slot,
                    row.size,
                    row.digest,
                    row.accepted_at_ms,
                    row.coverage.as_str(),
                    row.order_key
                ],
            ),
            Mutation::InsertCheckResult(row) => self.one(
                "check_result",
                "INSERT INTO check_result
                   (commit_id, check_name, asset, partition_key, run, task, severity, verdict,
                    accepted_at_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                params![
                    row.commit,
                    row.check,
                    row.asset,
                    row.partition.as_deref().unwrap_or(""),
                    row.run,
                    row.task,
                    row.severity.as_str(),
                    row.verdict.as_str(),
                    row.accepted_at_ms
                ],
            ),
            Mutation::InsertObservedSchema(row) => {
                let stored: Option<(String, String)> = self
                    .tx
                    .query_row(
                        "SELECT format, body FROM observed_schema WHERE digest = ?1",
                        [&row.digest],
                        |r| Ok((r.get(0)?, r.get(1)?)),
                    )
                    .optional()
                    .map_err(db)?;
                match stored {
                    Some((format, body)) if format == row.format && body == row.body => Ok(()),
                    Some(_) => Err(StoreError::Conflict(
                        "observed schema digest holds another schema".into(),
                    )),
                    None => self.one(
                        "observed_schema",
                        "INSERT INTO observed_schema (digest, format, body) VALUES (?1, ?2, ?3)",
                        params![row.digest, row.format, row.body],
                    ),
                }
            }
            Mutation::InsertOutputSchema(row) => self.one(
                "output_schema",
                "INSERT INTO output_schema
                   (commit_id, slot, run, task, schema_digest, row_count, shape)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                params![row.commit, row.slot, row.run, row.task, row.schema, row.rows, row.shape],
            ),
            Mutation::InsertCheckpoint(row) => self.one(
                "checkpoint",
                "INSERT INTO checkpoint
                   (run, task, epoch, commit_id, codec_contract, representation, store, bytes, size,
                    digest, delay_ms, wake_at_ms, committed_at_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)",
                params![
                    row.run,
                    row.task,
                    row.epoch,
                    row.commit,
                    row.codec_contract,
                    row.representation.as_str(),
                    row.store,
                    row.bytes,
                    row.size,
                    row.digest,
                    row.delay_ms,
                    row.wake_at_ms,
                    row.committed_at_ms
                ],
            ),
            Mutation::PutInputUnavailable(row) => self.one(
                "unavailability record",
                "INSERT INTO input_unavailable
                   (commit_id, slot, state, fault, run, task, epoch, reported_at_ms, reports,
                    cleared_at_ms, policy_generation)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)
                 ON CONFLICT (commit_id, slot) DO UPDATE SET
                   state = excluded.state, fault = excluded.fault, run = excluded.run,
                   task = excluded.task, epoch = excluded.epoch,
                   reported_at_ms = excluded.reported_at_ms, reports = excluded.reports,
                   cleared_at_ms = excluded.cleared_at_ms,
                   policy_generation = excluded.policy_generation",
                params![
                    row.commit,
                    row.slot,
                    row.state.as_str(),
                    row.fault.as_str(),
                    row.run,
                    row.task,
                    row.epoch,
                    row.reported_at_ms,
                    row.reports,
                    row.cleared_at_ms,
                    row.policy_generation
                ],
            ),
            Mutation::InsertEvent(row) => self.one(
                "event",
                "INSERT INTO event_outbox (run, task, epoch, kind, commit_id, at_ms, exported)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, 0)",
                params![row.run, row.task, row.epoch, row.kind.as_str(), row.commit, row.at_ms],
            ),
            Mutation::PutPropagation(row) => self.one(
                "propagation",
                "INSERT INTO propagation (run, task, after_task) VALUES (?1, ?2, ?3)
                 ON CONFLICT (run, task) DO UPDATE SET after_task = excluded.after_task",
                params![row.run, row.task, row.after],
            ),
            Mutation::DeletePropagation { run, task } => self
                .tx
                .execute("DELETE FROM propagation WHERE (run, task) = (?1, ?2)", params![run, task])
                .map(|_| ())
                .map_err(db),
            Mutation::PutScopeGeneration {
                kind,
                name,
                generation,
            } => self.one(
                "scope generation",
                "INSERT INTO scope_generation (kind, name, generation) VALUES (?1, ?2, ?3)
                 ON CONFLICT (kind, name) DO UPDATE SET generation = excluded.generation",
                params![kind.as_str(), name, generation],
            ),
            Mutation::InsertReservation(row) => self.one(
                "reservation",
                "INSERT INTO reservation (run, task, epoch, kind, name, slice, generation, state)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                params![
                    row.run,
                    row.task,
                    row.epoch,
                    row.scope.kind.as_str(),
                    row.scope.name,
                    row.scope.slice,
                    row.generation,
                    row.state.as_str()
                ],
            ),
            Mutation::SetReservations {
                run,
                task,
                epoch,
                state,
            } => self
                .tx
                .execute(
                    "UPDATE reservation SET state = ?4
                     WHERE (run, task, epoch) = (?1, ?2, ?3) AND state IN ('reserved', 'held')",
                    params![run, task, epoch, state.as_str()],
                )
                .map(|_| ())
                .map_err(db),
            Mutation::PutOnce(row) => self.one(
                "once admission",
                "INSERT INTO once_admission (name, slice, run, task, epoch, state, repeat_authorised,
                    admitted_at_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
                 ON CONFLICT (name, slice) DO UPDATE SET run = excluded.run, task = excluded.task,
                    epoch = excluded.epoch, state = excluded.state,
                    repeat_authorised = excluded.repeat_authorised,
                    admitted_at_ms = excluded.admitted_at_ms",
                params![
                    row.scope.name,
                    row.scope.slice,
                    row.run,
                    row.task,
                    row.epoch,
                    row.state.as_str(),
                    row.repeat_authorised,
                    row.admitted_at_ms
                ],
            ),
            Mutation::InsertHold(row) => self.one(
                "hold",
                "INSERT INTO hold (run, task, epoch, reason, commit_id, opened_at_ms, state)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                params![
                    row.run,
                    row.task,
                    row.epoch,
                    row.reason.as_str(),
                    row.commit,
                    row.opened_at_ms,
                    row.state.as_str()
                ],
            ),
            Mutation::CloseHold { run, task, epoch } => self.one(
                "hold",
                "UPDATE hold SET state = 'closed'
                 WHERE (run, task, epoch) = (?1, ?2, ?3) AND state = 'open'",
                params![run, task, epoch],
            ),
            Mutation::InsertResolution(row) => self.one(
                "resolution",
                "INSERT INTO resolution (run, task, epoch, action, actor, explanation, evidence,
                    commit_id, scopes, digest, at_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
                params![
                    row.run,
                    row.task,
                    row.epoch,
                    row.action.as_str(),
                    row.actor,
                    row.explanation,
                    row.evidence,
                    row.commit,
                    row.scopes,
                    row.digest,
                    row.at_ms
                ],
            ),
            Mutation::InsertProjectRevision(row) => self.one(
                "project revision",
                &format!(
                    "INSERT INTO project_revision ({PROJECT_REVISION})
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)"
                ),
                params![
                    row.generation,
                    row.project,
                    row.plan_digest,
                    row.desired_digest,
                    row.document,
                    row.actor,
                    row.source_ref,
                    row.applied_at_ms
                ],
            ),
            Mutation::PutFlow {
                expect_generation: None,
                row,
            } => self.one(
                "flow",
                &format!("INSERT INTO flow ({FLOW}) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)"),
                params![
                    row.name,
                    row.revision,
                    row.state.as_str(),
                    row.managed_by,
                    row.digest,
                    row.document,
                    row.changed_generation
                ],
            ),
            Mutation::PutFlow {
                expect_generation: Some(expected),
                row,
            } => self.one(
                "flow changed",
                "UPDATE flow SET revision = ?3, state = ?4, managed_by = ?5, digest = ?6,
                    document = ?7, changed_generation = ?8
                 WHERE name = ?1 AND changed_generation = ?2",
                params![
                    row.name,
                    expected,
                    row.revision,
                    row.state.as_str(),
                    row.managed_by,
                    row.digest,
                    row.document,
                    row.changed_generation
                ],
            ),
            Mutation::PutResource {
                expect_generation: None,
                row,
            } => self.one(
                "resource",
                &format!("INSERT INTO resource ({RESOURCE}) VALUES (?1, ?2, ?3, ?4, ?5, ?6)"),
                params![
                    row.kind.as_str(),
                    row.name,
                    row.digest,
                    row.document,
                    row.managed_by,
                    row.changed_generation
                ],
            ),
            Mutation::PutResource {
                expect_generation: Some(expected),
                row,
            } => self.one(
                "resource changed",
                "UPDATE resource SET digest = ?4, document = ?5, managed_by = ?6,
                    changed_generation = ?7
                 WHERE kind = ?1 AND name = ?2 AND changed_generation = ?3",
                params![
                    row.kind.as_str(),
                    row.name,
                    expected,
                    row.digest,
                    row.document,
                    row.managed_by,
                    row.changed_generation
                ],
            ),
            Mutation::InsertRunLink(row) => self.one(
                "run_link",
                "INSERT INTO run_link (run, parent, request, decision) VALUES (?1, ?2, ?3, ?4)",
                params![row.run, row.parent, row.request, row.decision],
            ),
            Mutation::InsertExpansion(row) => self
                .one(
                    "run of an expansion",
                    "UPDATE run SET tasks = tasks + ?2 WHERE run = ?1",
                    params![row.run, row.children],
                )
                .and_then(|()| self.one(
                "expansion",
                "INSERT INTO expansion (run, producer, template, commit_id, children, manifest,
                    sealed_at_ms) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                params![
                    row.run,
                    row.producer,
                    row.template,
                    row.commit,
                    row.children,
                    row.manifest,
                    row.sealed_at_ms
                ],
            )),
            Mutation::InsertBinding(row) => self.one(
                "binding",
                "INSERT INTO binding (run, task, source_run, commit_id) VALUES (?1, ?2, ?3, ?4)",
                params![row.run, row.task, row.source_run, row.commit],
            ),
            Mutation::InsertTombstone(row) => retention::insert_tombstone(&mut self.session(), &row),
            Mutation::SetTombstoneRemoved { run, at_ms } => {
                retention::set_removed(&mut self.session(), &run, at_ms)
            }
            Mutation::DeleteRunRows { run, table, limit } => {
                retention::delete_rows(&mut self.session(), &run, table, limit)
            }
            Mutation::PutPin(row) => retention::put_pin(&mut self.session(), &row),
            Mutation::DeletePin { kind, name } => {
                retention::delete_pin(&mut self.session(), kind, &name)
            }
            Mutation::ExpireOutput {
                commit,
                slot,
                at_ms,
            } => values::expire_output(&mut self.session(), &commit, &slot, at_ms),
            Mutation::RestoreOutput {
                commit,
                slot,
                bytes,
            } => values::restore_output(&mut self.session(), &commit, &slot, &bytes),
            Mutation::PutCondemned(row) => values::put_condemned(&mut self.session(), &row),
            Mutation::DeleteCondemned { store, digest } => {
                values::delete_condemned(&mut self.session(), &store, &digest)
            }
            Mutation::DeletePlan { revision } => {
                values::delete_plan(&mut self.session(), &revision)
            }
            Mutation::InsertAutomation(row) => {
                automation::insert_automation(&mut self.session(), &row)
            }
            Mutation::UpdateAutomation {
                expect_revision,
                expect_evaluation,
                row,
            } => automation::update_automation(
                &mut self.session(),
                expect_revision,
                expect_evaluation,
                &row,
            ),
            Mutation::DeleteAutomation { name } => {
                automation::delete_automation(&mut self.session(), &name)
            }
            Mutation::InsertRequest(row) => automation::insert_request(&mut self.session(), &row),
            Mutation::UpdateRequest {
                automation,
                key,
                expect_state,
                set,
            } => automation::update_request(
                &mut self.session(),
                &automation,
                &key,
                expect_state,
                &set,
            ),
            Mutation::DeleteRequest { automation, key } => {
                automation::delete_request(&mut self.session(), &automation, &key)
            }
            Mutation::InsertEvaluation(row) => {
                automation::insert_evaluation(&mut self.session(), &row)
            }
            Mutation::DeleteEvaluation {
                automation,
                evaluation,
            } => automation::delete_evaluation(&mut self.session(), &automation, evaluation),
            Mutation::InsertMember(row) => automation::insert_member(&mut self.session(), &row),
            Mutation::DeleteMembers { automation, limit } => {
                automation::delete_members(&mut self.session(), &automation, limit)
            }
            Mutation::Partitions(mutation) => {
                flow_store_api::partitions::apply(&mut self.session(), &mutation)
            }
            Mutation::Orders(mutation) => {
                flow_store_api::orders::apply(&mut self.session(), &mutation)
            }
            Mutation::Limits(mutation) => {
                flow_store_api::limits::apply(&mut self.session(), &mutation)
            }
            Mutation::Capture(mutation) => {
                flow_store_api::sources::apply(&mut self.session(), &mutation)
            }

            Mutation::Consumers(mutation) => {
                flow_store_api::consumers::apply(&mut self.session(), &mutation)
            }
        }
    }

    /// The shared retention statements (`flow_store_api::retention`) run in
    /// this transaction.
    fn session(&self) -> read::SqliteSession<'_> {
        read::SqliteSession { conn: &self.tx }
    }
}
