//! Test-only store clock. The native store reads time only through SQLite's
//! `unixepoch('subsec')` (its `now`, the ready query and the lifecycle
//! triggers), so a test holds that function fixed on each connection it uses.
//! Retry delays, leases and cutoffs then never elapse because a loaded host
//! was slow; each one passes only where the test moves the clock past it.

use super::{SqliteTaskStore, now};
use std::sync::{
    Arc,
    atomic::{AtomicI64, Ordering},
};

#[derive(Clone)]
pub(super) struct StoreClock(Arc<AtomicI64>);

impl StoreClock {
    /// Stop `store`'s clock at the time it reads now.
    pub(super) fn freeze(store: &SqliteTaskStore) -> Self {
        let clock = Self(Arc::new(AtomicI64::new(now(&store.conn).unwrap())));
        clock.hold(store);
        clock
    }

    /// Give another connection (a reopened, restored or peer store) this clock.
    pub(super) fn hold(&self, store: &SqliteTaskStore) {
        let at = self.0.clone();
        store
            .conn
            .create_scalar_function(
                "unixepoch",
                1,
                rusqlite::functions::FunctionFlags::SQLITE_UTF8
                    | rusqlite::functions::FunctionFlags::SQLITE_INNOCUOUS,
                move |ctx| match ctx.get::<String>(0)?.as_str() {
                    "subsec" => Ok(at.load(Ordering::SeqCst) as f64 / 1000.0),
                    other => Err(rusqlite::Error::UserFunctionError(
                        format!("unfrozen unixepoch({other:?})").into(),
                    )),
                },
            )
            .unwrap();
        assert_eq!(now(&store.conn).unwrap(), self.now());
    }

    pub(super) fn now(&self) -> i64 {
        self.0.load(Ordering::SeqCst)
    }

    /// Move every holding connection's clock forward to `at_ms`.
    pub(super) fn advance_to(&self, at_ms: i64) {
        assert!(at_ms >= self.now(), "the store clock only moves forward");
        self.0.store(at_ms, Ordering::SeqCst);
    }
}
