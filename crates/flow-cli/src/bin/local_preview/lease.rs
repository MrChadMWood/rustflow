//! One acknowledged lease at a time, for one dispatched ordinary attempt.

use super::{Error, Result, child::LEASE_MS};
use flow_model::{
    native_task::{Admission, TaskCommands},
    preview_submission::PreviewBudgets,
};
use std::{
    sync::{
        Mutex,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

#[path = "lease/postgres.rs"]
pub(super) mod postgres;

const DEFAULT: PreviewBudgets = PreviewBudgets::DEFAULT;
const RENEW_EVERY: Duration = Duration::from_millis(DEFAULT.renew_every_ms() as u64);
// Independent of the child limit: a blocked staging syscall must not keep an
// attempt alive indefinitely. This cannot preempt the syscall itself.
const SUPERVISION_LIMIT: Duration = Duration::from_millis(DEFAULT.supervision_ms());
pub(super) const STAGING_LIMIT: Duration = Duration::from_millis(DEFAULT.staging_ms as u64);
const _: () = assert!(DEFAULT.lease_ms() == LEASE_MS);

fn ms(value: u32) -> Duration {
    Duration::from_millis(u64::from(value))
}

/// The upper bound for one control-store exchange (attach, poll, claim,
/// renewal or one completion transaction), derived from the lease: one
/// seventh of it, 5 s for the 35 s preview lease. It bounds liveness only.
/// Authority still comes from the acknowledged lease window: a renewal or
/// completion exchange is further capped by the window that remains, and the
/// store refuses any completion outside the live fence and lease.
pub(super) const fn exchange_budget(lease_ms: u32) -> Duration {
    Duration::from_millis(lease_ms as u64 / 7)
}

/// The window kept for the final completion exchange equals one exchange.
const SQL_RESERVE: Duration = exchange_budget(LEASE_MS);

// A renewal sent on schedule is answered, or abandoned, while the lease it
// extends is still live; and a completion-time renewal plus the completion
// exchange fit inside one fresh lease.
const _: () = {
    let lease = Duration::from_millis(LEASE_MS as u64);
    let budget = exchange_budget(LEASE_MS);
    assert!(RENEW_EVERY.as_millis() + budget.as_millis() < lease.as_millis());
    assert!(
        SQL_RESERVE.as_millis() + RENEW_EVERY.as_millis() + budget.as_millis() <= lease.as_millis()
    );
    assert!(budget.as_millis() <= SQL_RESERVE.as_millis());
};

#[derive(Clone, Copy)]
pub(super) struct Window {
    local: Instant,
    until_ms: i64,
    stop_at: Instant,
    // The plan's budgets: the requested lease, renewal schedule, the
    // completion reserve (one exchange) and the final verification budget.
    budgets: PreviewBudgets,
}

impl Window {
    #[cfg(test)]
    pub(super) fn acknowledged_cutoffs(self) -> (i64, Instant) {
        (self.until_ms, self.stop_at)
    }

    #[cfg(test)]
    fn new(started: Instant, until_ms: i64, stop_at: Instant) -> Self {
        Self::for_claim(started, until_ms, stop_at, LEASE_MS)
    }

    fn for_claim(started: Instant, until_ms: i64, stop_at: Instant, lease_ms: u32) -> Self {
        Self {
            // Sample before the command. Transaction/ack latency never counts
            // as additional authority in the local clock.
            local: stop_at.min(started + Duration::from_millis(u64::from(lease_ms))),
            until_ms,
            stop_at,
            budgets: DEFAULT,
        }
    }

    /// The same window under a plan's configured budgets.
    pub(super) fn budgeted(self, budgets: PreviewBudgets) -> Self {
        Self { budgets, ..self }
    }

    pub(super) fn budgets(self) -> PreviewBudgets {
        self.budgets
    }

    /// A failed renewal exchange. Only a plan that declared its budgets
    /// reports an exhausted exchange distinctly; an unconfigured plan keeps
    /// the established lost-lease outcome for the same withheld exchange.
    pub(super) fn exchange_failure(self, sent: Instant) -> Error {
        if self.budgets != DEFAULT && sent.elapsed() >= ms(self.budgets.exchange_ms) {
            Error::ExchangeBudget
        } else {
            Error::LeaseLost
        }
    }

    fn remaining(self) -> Duration {
        self.remaining_at(Instant::now())
    }

    fn remaining_at(self, now: Instant) -> Duration {
        let wall = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .ok()
            .and_then(|d| i64::try_from(d.as_millis()).ok());
        self.local
            .saturating_duration_since(now)
            .min(Duration::from_millis(wall.map_or(0, |wall| {
                u64::try_from(self.until_ms.saturating_sub(wall)).unwrap_or(0)
            })))
    }

    pub(super) fn check(self) -> Result<()> {
        if self.remaining().is_zero() {
            Err(Error::LeaseLost)
        } else {
            Ok(())
        }
    }

    pub(super) fn io_deadline(self) -> Instant {
        let now = Instant::now();
        // The wall observation floors to milliseconds. Never use that last
        // partial millisecond to authorize a provider exchange.
        now + self
            .remaining_at(now)
            .saturating_sub(Duration::from_millis(1))
    }

    fn renew(self, control: &mut impl TaskCommands, claim: &Admission) -> Result<Self> {
        let lease_ms = self.budgets.lease_ms();
        // The control store bounds its wait by the exchange budget (SQLite
        // busy timeout); a configured plan reports that budget distinctly.
        self.renew_with(|sent| {
            control
                .renew(&claim.fence, lease_ms)
                .map_err(|_| self.exchange_failure(sent))
        })
    }

    fn renew_with(self, exchange: impl FnOnce(Instant) -> Result<i64>) -> Result<Self> {
        self.check()?;
        let started = Instant::now();
        let until = exchange(started)?;
        // Do not revive local permission if the last confirmed window ran out
        // while the next acknowledgement was outstanding.
        self.check()?;
        let acknowledged = Self::for_claim(started, until, self.stop_at, self.budgets.lease_ms())
            .budgeted(self.budgets);
        acknowledged.check()?;
        Ok(acknowledged)
    }

    pub(super) fn for_completion(
        self,
        control: &mut impl TaskCommands,
        claim: &Admission,
        cutoff: Option<i64>,
        artifact: bool,
    ) -> Result<Self> {
        self.check()?;
        if self.needs_completion_renewal(cutoff, artifact) {
            self.renew(control, claim)
        } else {
            Ok(self)
        }
    }

    fn needs_completion_renewal(self, cutoff: Option<i64>, artifact: bool) -> bool {
        let reserve = ms(self.budgets.exchange_ms);
        cutoff != Some(self.until_ms)
            && self.remaining()
                < reserve
                    + if artifact {
                        ms(self.budgets.staging_ms)
                    } else {
                        ms(self.budgets.renew_every_ms())
                    }
    }

    pub(super) fn verification_deadline(self) -> Instant {
        let reserve = ms(self.budgets.exchange_ms);
        Instant::now() + ms(self.budgets.staging_ms).min(self.remaining().saturating_sub(reserve))
    }
}

pub(super) struct Watch<'a> {
    window: Mutex<Result<Window>>,
    stop: Option<&'a AtomicBool>,
    budgets: PreviewBudgets,
}

impl Watch<'_> {
    /// The plan budgets this attempt runs under.
    pub(super) fn budgets(&self) -> PreviewBudgets {
        self.budgets
    }

    pub(super) fn check(&self) -> Result<()> {
        self.window()?.check()
    }

    pub(super) fn window(&self) -> Result<Window> {
        if self.stop.is_some_and(|stop| stop.load(Ordering::Relaxed)) {
            return Err(Error::LeaseLost);
        }
        let state = self.window.lock().map_err(|_| Error::LeaseLost)?;
        match *state {
            Ok(window) => Ok(window),
            Err(Error::LeaseRenewalStale) => Err(Error::LeaseRenewalStale),
            Err(Error::ExchangeBudget) => Err(Error::ExchangeBudget),
            Err(_) => Err(Error::LeaseLost),
        }
    }
}

pub(super) fn supervise<T>(
    control: &mut (impl TaskCommands + Send),
    claim: &Admission,
    started: Instant,
    budgets: PreviewBudgets,
    prepare: impl FnOnce(&Watch) -> Result<T>,
) -> Result<(T, Window)> {
    let stop_at = started + Duration::from_millis(budgets.supervision_ms());
    supervise_with(
        Window::for_claim(started, claim.lease_until_ms, stop_at, budgets.lease_ms())
            .budgeted(budgets),
        started,
        None,
        |window| window.renew(control, claim),
        prepare,
    )
}

fn supervise_with<T>(
    initial: Window,
    started: Instant,
    stop: Option<&AtomicBool>,
    renew: impl FnMut(Window) -> Result<Window> + Send,
    prepare: impl FnOnce(&Watch) -> Result<T>,
) -> Result<(T, Window)> {
    let (prepared, window) = supervise_parts(initial, started, stop, renew, prepare)?;
    let window = window?;
    window.check()?;
    Ok((prepared?, window))
}

/// Supervise one attempt and return the prepared result separately from the
/// renewal state after the renewer joined. `Ok` for the second part means
/// every renewal exchange was acknowledged, even if preparation failed.
fn supervise_parts<T>(
    initial: Window,
    started: Instant,
    stop: Option<&AtomicBool>,
    mut renew: impl FnMut(Window) -> Result<Window> + Send,
    prepare: impl FnOnce(&Watch) -> Result<T>,
) -> Result<(Result<T>, Result<Window>)> {
    initial.check()?;
    let watch = Watch {
        window: Mutex::new(Ok(initial)),
        stop,
        budgets: initial.budgets,
    };
    let renew_every = ms(initial.budgets.renew_every_ms());
    thread::scope(|scope| {
        // Drop the sender on unwind as well, so a panic cannot keep the scope
        // waiting on an idle renewer. Never hold the state lock across SQLite.
        let (done, wake) = mpsc::channel::<()>();
        let status = &watch;
        let renewer = thread::Builder::new()
            .spawn_scoped(scope, move || {
                let mut window = initial;
                // Schedule from before the claim, not after slow staging.
                let mut next = started + renew_every;
                while let Err(mpsc::RecvTimeoutError::Timeout) =
                    wake.recv_timeout(next.saturating_duration_since(Instant::now()))
                {
                    next = Instant::now() + renew_every;
                    let updated = status.window().and_then(|_| renew(window));
                    let mut state = status.window.lock().expect("lease status lock");
                    match updated {
                        Ok(confirmed) => {
                            window = confirmed;
                            *state = Ok(confirmed);
                        }
                        Err(error) => {
                            *state = Err(error);
                            break;
                        }
                    }
                }
            })
            .map_err(|_| Error::LeaseLost)?;
        let prepared = prepare(&watch);
        drop(done);
        // A renewal already in flight must finish before we use the prepared
        // result. In particular, an unacknowledged renewal is not permission
        // to submit completion even if the preceding window is still live.
        renewer.join().map_err(|_| Error::LeaseLost)?;
        Ok((prepared, watch.window()))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runner::{Publication, store::open_sqlite_worker};
    use flow_model::{
        identity::blob_digest,
        native_task::{
            Cancellation, Completion, Invocation, InvocationId, LossPolicy, OutcomeStatus,
        },
        preview_submission::PreviewSubmission,
        result_bundle::{ProposedOutcome, ResultBundle, ReturnValue},
    };
    use flow_store::native_task::{
        SqliteTaskStore,
        local_preview::{NAMESPACE, RUN, output_contract},
    };
    use std::{collections::BTreeMap, fs, os::unix::fs::DirBuilderExt, path::PathBuf};

    struct TestDb(PathBuf);

    impl TestDb {
        fn new(label: &str) -> Self {
            let root = std::env::temp_dir()
                .join(format!("flow-local-renew-{}-{label}", std::process::id()));
            fs::DirBuilder::new().mode(0o700).create(&root).unwrap();
            Self(root)
        }

        fn dispatch(&self) -> (SqliteTaskStore, SqliteTaskStore, Admission, String, i64) {
            let path = self.0.join("run.sqlite");
            let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
            let digest = blob_digest(b"renew-test");
            let invocation = Invocation {
                id: InvocationId {
                    run: RUN.into(),
                    revision: digest.clone(),
                    task: "work".into(),
                },
                definition: digest.clone(),
                inputs: digest,
                output_contract: output_contract(),
                loss_policy: LossPolicy::Hold,
            };
            let cutoff = i64::try_from(
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap()
                    .as_millis(),
            )
            .unwrap()
                + 30_000;
            store
                .submit_local_preview_plan_with_deadlines(
                    &[PreviewSubmission {
                        invocation: &invocation,
                        predecessors: &[],
                        retry: None,
                    }],
                    None,
                    &[],
                    &BTreeMap::from([("work".into(), cutoff)]),
                )
                .unwrap();
            let worker = store.register_worker("test-worker").unwrap();
            let claim = store
                .claim(&invocation.id, &worker, 20_000)
                .unwrap()
                .unwrap();
            let control = open_sqlite_worker(&path, store.deployment()).unwrap();
            (store, control, claim, worker, cutoff)
        }
    }

    impl Drop for TestDb {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn prepared(claim: &Admission) -> (Completion, ResultBundle) {
        let bundle = ResultBundle::new(
            NAMESPACE,
            ProposedOutcome::Succeeded {
                returned: Some(ReturnValue::Bool(false)),
                outputs: vec![],
                checks: vec![],
            },
        )
        .unwrap();
        let completion = Completion {
            fence: claim.fence.clone(),
            commit: format!("local:{}", claim.fence.attempt),
            status: OutcomeStatus::Succeeded,
            outcome: bundle.outcome_digest(),
        };
        (completion, bundle)
    }

    #[test]
    fn exchange_budget_is_derived_from_the_lease() {
        assert_eq!(exchange_budget(LEASE_MS), Duration::from_secs(5));
        assert_eq!(postgres::EXCHANGE_BUDGET, exchange_budget(LEASE_MS));
        assert_eq!(SQL_RESERVE, postgres::EXCHANGE_BUDGET);
        assert_eq!(exchange_budget(7_000), Duration::from_secs(1));
        // A completion exchange starting inside the reserve still cannot
        // outlive the confirmed window: its deadline is capped by the window.
        let now = Instant::now();
        let window = Window::new(
            now,
            i64::try_from(
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap()
                    .as_millis(),
            )
            .unwrap()
                + 1_000,
            now + SUPERVISION_LIMIT,
        );
        let until = window
            .io_deadline()
            .min(Instant::now() + postgres::EXCHANGE_BUDGET);
        assert!(until <= now + Duration::from_secs(1));
    }

    #[test]
    fn final_refresh_uses_the_original_cutoff_and_fence() {
        let db = TestDb::new("refresh");
        let (mut work, mut control, claim, _, cutoff) = db.dispatch();
        let now = Instant::now();
        let initial = Window::new(now, claim.lease_until_ms, now + SUPERVISION_LIMIT);
        assert!(claim.lease_until_ms < cutoff);
        let window = initial
            .for_completion(&mut control, &claim, Some(cutoff), true)
            .unwrap();
        assert_eq!(window.until_ms, cutoff);
        let (completion, bundle) = prepared(&claim);
        assert_eq!(
            work.complete_bundle(&completion, &bundle)
                .unwrap()
                .completion,
            completion
        );
        assert!(matches!(
            window.renew(&mut control, &claim),
            Err(Error::LeaseLost)
        ));
        assert_eq!(
            work.lookup(&completion.commit).unwrap().unwrap().completion,
            completion
        );
    }

    #[test]
    fn uncertain_completion_requires_the_exact_original_immutable_result() {
        let db = TestDb::new("completion-readback");
        let (mut work, reader, claim, worker, _) = db.dispatch();
        let now = Instant::now();
        let publication = Publication::Fenced(Window::new(
            now,
            claim.lease_until_ms,
            now + SUPERVISION_LIMIT,
        ));
        let (completion, bundle) = prepared(&claim);
        let confirm = |completion: &Completion, bundle: Option<&ResultBundle>, error| {
            publication.confirm(&reader, completion, bundle, Err(error))
        };
        // An absent receipt gives no acceptance or authority to try again.
        assert!(matches!(
            confirm(&completion, Some(&bundle), Error::Native),
            Err(Error::CompletionUnknown)
        ));
        assert!(
            work.claim(&claim.fence.invocation, &worker, LEASE_MS)
                .unwrap()
                .is_none()
        );

        // Native acceptance commits; discard the response before the runner
        // sees it. The original result can be confirmed by a different handle.
        let receipt = work.complete_bundle(&completion, &bundle).unwrap();
        assert!(confirm(&completion, Some(&bundle), Error::Native).is_ok());
        let mut other = completion.clone();
        other.fence.attempt = "other-attempt".into();
        assert!(matches!(
            confirm(&other, Some(&bundle), Error::Native),
            Err(Error::CompletionUnknown)
        ));
        assert!(matches!(
            confirm(&completion, None, Error::Native),
            Err(Error::CompletionUnknown)
        ));
        assert!(matches!(
            confirm(&completion, Some(&bundle), Error::CompletionStale),
            Err(Error::CompletionStale)
        ));
        assert_eq!(work.lookup(&completion.commit).unwrap(), Some(receipt));
        assert_eq!(work.pending_outcomes(2).unwrap().len(), 1);
    }

    #[test]
    fn cancellation_during_preparation_cannot_hand_off_a_result() {
        let db = TestDb::new("cancel");
        let (mut work, mut control, claim, worker, _) = db.dispatch();
        let id = &claim.fence.invocation;
        let (completion, bundle) = prepared(&claim);
        assert_eq!(work.cancel(id).unwrap(), Cancellation::HeldForRecovery);
        // Only accelerate scheduling the first renewal, not the native clock.
        let started = Instant::now() - RENEW_EVERY;
        let result = supervise(
            &mut control,
            &claim,
            started,
            PreviewBudgets::DEFAULT,
            |watch| {
                eprintln!(
                    "waiting with no time limit; a hang here means: renewal did not observe cancellation"
                );
                while watch.check().is_ok() {
                    thread::sleep(Duration::from_millis(5));
                }
                Ok(()) // even a successful late preparation must not be published
            },
        );
        assert!(matches!(result, Err(Error::LeaseLost)));
        assert!(work.complete_bundle(&completion, &bundle).is_err());
        assert!(work.lookup(&completion.commit).unwrap().is_none());
        assert!(work.claim(id, &worker, LEASE_MS).unwrap().is_none());
    }

    #[test]
    fn committed_but_unacknowledged_renewal_cannot_hand_off_a_result() {
        let db = TestDb::new("missing-ack");
        let (mut work, mut control, claim, worker, cutoff) = db.dispatch();
        let (committed, observe_commit) = mpsc::channel();
        let (prepared_tx, observe_prepared) = mpsc::channel();
        let fence = &claim;
        let started = Instant::now() - RENEW_EVERY;
        let result = supervise_with(
            Window::new(started, claim.lease_until_ms, started + SUPERVISION_LIMIT),
            started,
            None,
            move |window| {
                let renewed = window.renew(&mut control, fence)?;
                committed.send(renewed.until_ms).unwrap();
                eprintln!(
                    "waiting with no time limit; a hang here means: the preparation never observed the renewal"
                );
                observe_prepared.recv().unwrap();
                Err(Error::LeaseLost) // discard the already-committed acknowledgement
            },
            |watch| {
                eprintln!(
                    "waiting with no time limit; a hang here means: the renewal never committed"
                );
                assert_eq!(observe_commit.recv().unwrap(), cutoff);
                assert!(watch.check().is_ok()); // preceding window is still live
                prepared_tx.send(()).unwrap();
                Ok(())
            },
        );
        assert!(matches!(result, Err(Error::LeaseLost)));
        let (completion, _) = prepared(&claim);
        assert!(work.lookup(&completion.commit).unwrap().is_none());
        // The native dispatch still exists under the renewed lease. A missing
        // ack doesn't mean rollback or authorize a duplicate launch.
        assert!(
            work.claim(&claim.fence.invocation, &worker, LEASE_MS)
                .unwrap()
                .is_none()
        );
    }
}
