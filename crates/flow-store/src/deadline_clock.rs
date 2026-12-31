//! The clock every reader-lifetime and owner-invocation deadline check samples.
//!
//! Outside tests this is exactly [`Instant::now`]. Anchors (a reader's
//! `opened_at`, an owner's `owner_started`, an operation's `started`) always
//! sample the real clock; only the *check* "has this deadline passed?" goes
//! through [`now`].
//!
//! # Test clock
//!
//! Under `cfg(test)` the check clock is frozen by default. It reads a fixed
//! process-wide instant that precedes every anchor the test process takes, so
//! elapsed wall time alone never expires a reader, read operation or owner. The
//! flow-store lib tests run unoptimized and in parallel on loaded hosts, and
//! most of them keep one reader or owner open across many proof phases while
//! asserting rows, bytes, identity, refusals and rollback, not elapsed time; a
//! wall-clock deadline there is a false failure.
//!
//! Deadline oracles stay deterministic on the frozen clock, through the
//! ordinary deadline checks:
//! - back-date an anchor from this clock (`deadline_clock::now() - lifetime`),
//!   which lands at or before the frozen instant;
//! - advance an active read operation's clock sample to its deadline with
//!   `read_operation::advance_clock_to_deadline_for_test`; or
//! - instead of sleeping past a bound, [`elapse`] it: this thread's clock jumps
//!   to the real instant `now + d` and stays there, so every anchor taken before
//!   the call whose bound is at most `d` has expired, whatever the host load.
//!   [`resume`] returns to the frozen instant for later, fresh anchors.
//!   Call it as soon as the oracle is asserted when the test goes on: until
//!   then this thread's checks see real time plus `d`, so a long-lived owner
//!   or reader anchored before the call is charged its real age, and on a
//!   loaded host its own longer bound (an owner's `invocation_deadline_ms`)
//!   can pass too.
//!
//! ## Real-clock opt-in
//!
//! A test that genuinely proves real elapsed-time expiry opts in visibly with
//! `let _clock = deadline_clock::real_clock();` on the thread that checks the
//! deadline. Such a test must keep its expiry window free of unbounded durable
//! work: it starts the window after setup (a short explicit lifetime anchored
//! after setup, or an anchor back-dated so the window is already spent). The
//! opt-in tests are deliberately few:
//! - `workspace::backup::tests::real_elapsed_deadline_aborts_without_renewal_or_complete_seal`:
//!   the backup invocation budget expires on real elapsed time during the copy
//!   loop; setup time can only make the expected refusal earlier;
//! - `workspace::read_operation::tests::native_phase_rechecks_real_deadline_on_success_and_error`:
//!   the read-operation allowance observes a real elapsed short lifetime inside
//!   a native phase, with no work in the window before the phase sleeps.
//!
//! Every other expiry oracle, including the short-lifetime read-operation,
//! launch, source and backup tests that used to sleep past a bound, uses the
//! deterministic controls above.
#[cfg(not(test))]
#[inline]
pub(crate) fn now() -> std::time::Instant {
    #[cfg(feature = "invocation-clock-fixture")]
    if let Some(held) = fixture_hold::HELD.get() {
        return *held;
    }
    std::time::Instant::now()
}

/// Fixture-only hold of this clock in a whole fixture-driver process.
///
/// A process-level fixture whose oracle is not elapsed time (a setup compile,
/// whose approval lives until the owner's `invocation_deadline_ms`) cannot keep
/// a candidate's ten-second owner lifetime from passing on a loaded host. Its
/// driver calls `invocation_clock_fixture::hold_owner_clock` before opening the
/// store: every later check here then reads an instant that precedes every
/// anchor, as the lib-test clock does, so no reader lifetime or owner deadline
/// passes in that process. Only builds that enable `invocation-clock-fixture`
/// (flow-runtime's examples) contain it; no product command calls it.
#[cfg(all(not(test), feature = "invocation-clock-fixture"))]
pub(crate) mod fixture_hold {
    use std::{
        sync::OnceLock,
        time::{Duration, Instant},
    };

    pub(super) static HELD: OnceLock<Instant> = OnceLock::new();

    pub(crate) fn hold() {
        HELD.get_or_init(|| {
            Instant::now()
                .checked_sub(Duration::from_secs(7 * 24 * 60 * 60))
                .expect("held deadline clock")
        });
    }
}

#[cfg(test)]
pub(crate) use test_clock::{elapse, now, real_clock, resume};

#[cfg(test)]
mod test_clock {
    use std::{
        cell::Cell,
        sync::LazyLock,
        time::{Duration, Instant},
    };

    /// Precedes every anchor of the test process: it is taken at first use and
    /// moved back by more than any test process lives. Instants before boot are
    /// representable on Linux.
    static FROZEN: LazyLock<Instant> = LazyLock::new(|| {
        Instant::now()
            .checked_sub(Duration::from_secs(7 * 24 * 60 * 60))
            .expect("frozen deadline clock")
    });

    thread_local! {
        static REAL: Cell<bool> = const { Cell::new(false) };
        static ELAPSED: Cell<Option<Instant>> = const { Cell::new(None) };
    }

    pub(crate) fn now() -> Instant {
        if REAL.with(Cell::get) {
            Instant::now()
        } else {
            ELAPSED.with(Cell::get).unwrap_or(*FROZEN)
        }
    }

    /// Deterministically elapse `bound` on this thread's frozen clock: it jumps
    /// to the real instant `now + bound` and stays there. Replaces sleeping
    /// past an explicit bound; work after the call is never measured.
    pub(crate) fn elapse(bound: Duration) {
        assert!(!REAL.with(Cell::get), "a real-clock test sleeps instead");
        let at = Instant::now() + bound;
        ELAPSED.with(|elapsed| elapsed.set(Some(elapsed.get().map_or(at, |old| old.max(at)))));
    }

    /// Return this thread's clock to the frozen instant after [`elapse`], so a
    /// reader or owner anchored after the expiry oracle is live again.
    pub(crate) fn resume() {
        ELAPSED.with(|elapsed| elapsed.set(None));
    }

    /// Opt this thread's deadline checks into the real clock until the guard
    /// drops. Only for tests that prove real elapsed-time expiry; see the
    /// module documentation.
    #[must_use]
    pub(crate) fn real_clock() -> RealClock {
        RealClock(REAL.with(|real| real.replace(true)))
    }

    pub(crate) struct RealClock(bool);

    impl Drop for RealClock {
        fn drop(&mut self) {
            REAL.with(|real| real.set(self.0));
        }
    }

    #[test]
    fn frozen_clock_never_expires_a_live_anchor_but_expires_a_back_dated_one() {
        let lifetime = Duration::from_millis(1024);
        let anchor = Instant::now();
        assert!(now() < anchor + lifetime);
        assert!(now() >= now() - lifetime + lifetime);
        assert_eq!(now(), now());
        {
            let _clock = real_clock();
            assert!(now() >= anchor);
            let back_dated = now() - lifetime;
            assert!(now() >= back_dated + lifetime);
        }
        assert!(now() < anchor);
        let before = Instant::now();
        elapse(lifetime);
        assert!(now() >= before + lifetime);
        assert!(now() < Instant::now() + lifetime);
        assert_eq!(now(), now());
        resume();
        assert!(now() < before);
    }
}
