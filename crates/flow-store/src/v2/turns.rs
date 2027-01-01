//! Writers take turns on one SQLite deployment.
//!
//! SQLite admits one writer at a time, and its busy handler is not a queue:
//! a connection that meets the writer lock sleeps and tries again, so a
//! process that commits and at once begins its next write (a busy worker)
//! takes the lock again before a sleeping waiter wakes. On a busy deployment
//! a waiting command could be passed over until its wait ran out, though the
//! deployment was making progress all along.
//!
//! Every write therefore first takes its turn at the deployment's writers
//! file (`<database>-writers`, an advisory `flock` beside the file):
//!
//! 1. The turn is free: take it, begin `BEGIN IMMEDIATE` (waiting for the
//!    write in progress, if any, to finish), then give the turn up.
//! 2. The turn is taken: another writer is already waiting for the lock.
//!    Wait for the turn, polling. The writer that held the lock cannot
//!    begin again before the waiter: it waits for the turn too, so the
//!    writers alternate.
//!
//! A writer holds the turn only while it waits for the lock, never during
//! its transaction, and each wait polls every millisecond, so a turn is
//! handed over within about a millisecond of a commit.
//!
//! How long a write waits: as long as the deployment makes progress. It
//! gives up (`StoreError::Transient`, the command's `DEPLOY_UNREACHABLE`)
//! only when no other write committed for the whole wait bound (five
//! seconds unless [`super::SqliteStore::set_wait_bound`] changes it): one
//! write held the deployment that long, or the process holding the turn
//! stopped. A turn holder that does not take a free lock within
//! [`STALLED`] (a stopped process) is passed: the waiter takes the lock if
//! it is free, without waiting for it, and otherwise goes on waiting.
//!
//! The turn is advisory and only orders this module's writers. A process
//! that writes the file without it (an `sqlite3` shell) only meets SQLite's
//! own lock, and correctness never depends on the turn: the writer lock of
//! `BEGIN IMMEDIATE` is still the whole lock order.

use super::db;
use flow_store_api::{StoreError, StoreResult};
use rusqlite::{Connection, Transaction, TransactionBehavior};
use std::cell::Cell;
use std::fs::{File, OpenOptions, TryLockError};
use std::path::Path;
use std::time::{Duration, Instant};

/// How long a write waits without any other write committing. Default.
pub(super) const WAIT_BOUND: Duration = Duration::from_secs(5);
/// How often a waiting writer looks at the lock and the turn again.
const POLL: Duration = Duration::from_millis(1);
/// How long a turn holder may leave a free lock untaken before it is passed.
pub(super) const STALLED: Duration = Duration::from_millis(100);

thread_local! {
    /// The busy wait of this thread's current statement: its bound and when
    /// the present `SQLITE_BUSY` was first met.
    static WAIT: Cell<(Duration, Instant)> = Cell::new((WAIT_BOUND, Instant::now()));
}

/// The busy handler of every connection: poll the lock every millisecond
/// for the bound of the thread's current transaction ([`with_bound`]).
/// SQLite's own handler sleeps up to 100 ms between tries.
pub(super) fn busy(count: i32) -> bool {
    WAIT.with(|wait| {
        let (bound, mut since) = wait.get();
        let now = Instant::now();
        if count == 0 {
            since = now;
            wait.set((bound, since));
        }
        let waited = now.saturating_duration_since(since);
        if waited >= bound {
            return false;
        }
        std::thread::sleep(POLL.min(bound - waited));
        true
    })
}

/// Set the busy bound of this thread's statements until the next call.
pub(super) fn with_bound(bound: Duration) {
    WAIT.with(|wait| wait.set((bound, wait.get().1)));
}

/// The deployment's writers file, opened once per store.
pub(super) struct Turns {
    file: File,
}

impl Turns {
    /// Open (creating, owner-only) the writers file of `database`.
    pub(super) fn open(database: &Path) -> StoreResult<Self> {
        let mut path = database.as_os_str().to_owned();
        path.push("-writers");
        let mut options = OpenOptions::new();
        options.read(true).write(true).create(true).truncate(false);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options
                .mode(0o600)
                .custom_flags(rustix::fs::OFlags::NOFOLLOW.bits() as i32);
        }
        let file = options
            .open(path)
            .map_err(|error| StoreError::Backend(Box::new(error)))?;
        Ok(Self { file })
    }

    /// `BEGIN IMMEDIATE` on `conn` once it is this writer's turn (module
    /// documentation), waiting no longer than `bound` without progress.
    pub(super) fn begin<'c>(
        &self,
        conn: &'c Connection,
        bound: Duration,
    ) -> StoreResult<Transaction<'c>> {
        with_bound(bound);
        if self.take()? {
            return self.begin_holding(conn);
        }
        // Another writer waits for the lock: wait for the turn, watching
        // other writes commit (`PRAGMA data_version` changes).
        let version = |conn: &Connection| -> StoreResult<i64> {
            conn.query_row("PRAGMA data_version", [], |row| row.get(0))
                .map_err(db)
        };
        let mut seen = version(conn)?;
        let mut moved = Instant::now();
        loop {
            std::thread::sleep(POLL);
            if self.take()? {
                return self.begin_holding(conn);
            }
            let now = version(conn)?;
            if now != seen {
                (seen, moved) = (now, Instant::now());
                continue;
            }
            let still = moved.elapsed();
            if still < STALLED.min(bound) {
                continue;
            }
            // Nothing committed for a while: either one write is long, or
            // the turn's holder stopped before it took a free lock. Take
            // the lock only if it is free.
            with_bound(Duration::ZERO);
            let taken = Transaction::new_unchecked(conn, TransactionBehavior::Immediate);
            with_bound(bound);
            match taken {
                Ok(tx) => return Ok(tx),
                Err(error) if !is_busy(&error) => return Err(db(error)),
                Err(_) if still >= bound => return Err(held(bound)),
                Err(_) => {}
            }
        }
    }

    /// Begin while holding the turn; give the turn up once begun or failed.
    fn begin_holding<'c>(&self, conn: &'c Connection) -> StoreResult<Transaction<'c>> {
        let begun = Transaction::new_unchecked(conn, TransactionBehavior::Immediate);
        let released = self.file.unlock();
        let tx = begun.map_err(|error| {
            if is_busy(&error) {
                held(WAIT.with(|wait| wait.get().0))
            } else {
                db(error)
            }
        })?;
        released.map_err(|error| StoreError::Backend(Box::new(error)))?;
        Ok(tx)
    }

    /// Take the turn if it is free.
    fn take(&self) -> StoreResult<bool> {
        match self.file.try_lock() {
            Ok(()) => Ok(true),
            Err(TryLockError::WouldBlock) => Ok(false),
            Err(TryLockError::Error(error)) => Err(StoreError::Backend(Box::new(error))),
        }
    }
}

fn is_busy(error: &rusqlite::Error) -> bool {
    matches!(
        error.sqlite_error_code(),
        Some(rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked)
    )
}

fn held(bound: Duration) -> StoreError {
    StoreError::Transient(format!(
        "database is locked: no other write finished for {} ms while this one waited for \
         its turn (a write held the deployment that long, or its process is stopped)",
        bound.as_millis()
    ))
}
