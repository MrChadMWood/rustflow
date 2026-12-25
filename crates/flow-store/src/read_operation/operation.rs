//! Owns one connection's read lifetime and inherited work and memory admission.
//! Borrowing an allowance or invocation identity never confers proof authority.
use super::{State, bind_root, clear_context_cache, same_profile};
use crate::workspace::{Connection, Error, OperationalProfile, Root, db_error};
use std::{
    cell::RefCell,
    collections::BTreeMap,
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

thread_local! {
    // Handles are scoped to one synchronous operation and one connection, never
    // shared across workspaces or retained as process-wide validation authority.
    static ACTIVE: RefCell<BTreeMap<usize, Weak<State>>> = const { RefCell::new(BTreeMap::new()) };
}

pub(super) fn key(connection: &Connection) -> usize {
    std::ptr::from_ref(connection) as usize
}
pub(super) fn active(connection: &Connection) -> Option<Arc<State>> {
    ACTIVE.with(|map| map.borrow().get(&key(connection)).and_then(Weak::upgrade))
}

/// Private counters. Proof consumers can check or debit, but never install a
/// deadline, replenish an allowance, or change the SQLite cleanup policy.
pub(super) struct Allowance {
    active: AtomicBool,
    commit_handoff: AtomicBool,
    remaining: AtomicUsize,
    stopped: AtomicU8,
    deadline: Instant,
    #[cfg(test)]
    advance_clock_to_deadline: AtomicBool,
    observation_resources: Mutex<Option<ObservationResources>>,
    native_owned_bytes: AtomicUsize,
    native_owned_unknown: AtomicBool,
    unbounded_native_loads: AtomicUsize,
    resource_owner: Arc<()>,
}

#[derive(Clone, Copy)]
#[repr(u8)]
enum Failure {
    Resource = 1,
    Deadline = 2,
}

// One monotone reservation authority for the lifetime of this native operation.
// It is deliberately not keyed by a cut: values can remain live across writes.
// Dropping an observation Budget or evicting a memo never refunds these counters.
struct ObservationResources {
    memory: usize,
    staging: usize,
    descriptors: usize,
    source_work: usize,
}

impl Allowance {
    pub(super) fn new(work: usize, deadline: Instant) -> Self {
        Self {
            active: AtomicBool::new(true),
            commit_handoff: AtomicBool::new(false),
            remaining: AtomicUsize::new(work),
            stopped: AtomicU8::new(0),
            deadline,
            #[cfg(test)]
            advance_clock_to_deadline: AtomicBool::new(false),
            observation_resources: Mutex::new(None),
            native_owned_bytes: AtomicUsize::new(0),
            native_owned_unknown: AtomicBool::new(false),
            unbounded_native_loads: AtomicUsize::new(0),
            resource_owner: Arc::new(()),
        }
    }

    fn invocation_live(&self) -> bool {
        self.active.load(Ordering::Relaxed) && !self.commit_handoff.load(Ordering::Relaxed)
    }

    fn retire(&self) {
        self.active.store(false, Ordering::Relaxed);
    }

    fn handoff(&self) -> Result<(), Error> {
        self.check()?;
        self.commit_handoff.store(true, Ordering::Relaxed);
        Ok(())
    }

    fn sqlite_interrupt(&self) -> bool {
        // Only the first failed step interrupts. Later VM steps allow rollback
        // and cleanup, but the owning operation still returns the latched error.
        self.invocation_live() && self.failure().is_none() && self.step(1).is_err()
    }

    fn failure(&self) -> Option<Error> {
        match self.stopped.load(Ordering::Relaxed) {
            n if n == Failure::Resource as u8 => Some(Error("RESOURCE_LIMIT")),
            n if n == Failure::Deadline as u8 => Some(Error("ARTIFACT_DEADLINE")),
            _ => None,
        }
    }

    fn stop(&self, failure: Failure) {
        self.stopped.store(failure as u8, Ordering::Relaxed);
    }

    /// Record the result of an in-progress, checked finite admission (e.g.
    /// proof-stack depth). Unlike a new manual refusal, do not sample time again.
    pub(super) fn latch_resource_exhaustion(&self) -> Error {
        self.stop(Failure::Resource);
        Error("RESOURCE_LIMIT")
    }

    pub(super) fn check(&self) -> Result<(), Error> {
        if self.commit_handoff.load(Ordering::Relaxed) {
            return Ok(());
        }
        if let Some(error) = self.failure() {
            return Err(error);
        }
        let now = crate::deadline_clock::now();
        #[cfg(test)]
        let now = if self.advance_clock_to_deadline.load(Ordering::Relaxed) {
            now.max(self.deadline)
        } else {
            now
        };
        if now >= self.deadline {
            self.stop(Failure::Deadline);
            return Err(Error("ARTIFACT_DEADLINE"));
        }
        Ok(())
    }

    pub(super) fn step(&self, units: usize) -> Result<(), Error> {
        if self.commit_handoff.load(Ordering::Relaxed) {
            return Ok(());
        }
        self.check()?;
        self.remaining
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |left| {
                left.checked_sub(units)
            })
            .map_err(|_| self.latch_resource_exhaustion())?;
        Ok(())
    }

    fn refuse_resource(&self) -> Error {
        if let Err(error) = self.check() {
            return error;
        }
        if !self.commit_handoff.load(Ordering::Relaxed) {
            let _ = self.stopped.compare_exchange(
                0,
                Failure::Resource as u8,
                Ordering::Relaxed,
                Ordering::Relaxed,
            );
            return self.failure().unwrap_or(Error("RESOURCE_LIMIT"));
        }
        Error("RESOURCE_LIMIT")
    }

    #[cfg(test)]
    fn work_available(&self, units: usize) -> bool {
        self.failure().is_none() && self.remaining.load(Ordering::Relaxed) >= units
    }

    pub(super) fn observations_joined(&self) -> Result<bool, Error> {
        self.observation_resources
            .lock()
            .map(|resources| resources.is_some())
            .map_err(|_| Error("CORRUPT_STORE"))
    }

    pub(super) fn begin_unbounded_native_load(&self) -> Result<NativeLoad<'_>, Error> {
        if self.observations_joined()? {
            return Err(self.refuse_resource());
        }
        self.unbounded_native_loads.fetch_add(1, Ordering::Relaxed);
        Ok(NativeLoad(self))
    }

    pub(super) fn note_unmeasured_native_output(&self) {
        self.native_owned_unknown.store(true, Ordering::Relaxed);
    }

    fn has_unbounded_native_memory(&self) -> bool {
        self.unbounded_native_loads.load(Ordering::Relaxed) != 0
            || self.native_owned_unknown.load(Ordering::Relaxed)
    }

    fn join_observations(&self, p: &OperationalProfile) -> Result<(), Error> {
        let mut resources = self
            .observation_resources
            .lock()
            .map_err(|_| Error("CORRUPT_STORE"))?;
        if resources.is_none() {
            let fixed = flow_model::identity::canonical_size(&p.payload, p.limits)?
                .checked_mul(128)
                .and_then(|n| n.checked_add(65536))
                .ok_or_else(|| self.refuse_resource())?;
            let memory = p
                .limit("parser_memory_bytes")?
                .checked_sub(self.native_owned_bytes.load(Ordering::Relaxed))
                .and_then(|n| n.checked_sub(fixed))
                .ok_or_else(|| self.refuse_resource())?;
            *resources = Some(ObservationResources {
                memory,
                staging: p.limit("observation_staging_bytes")?,
                // Root + operation root + owner/content locks + SQLite main,
                // WAL/SHM + at most four transient native capture/verify handles.
                // The observation reader adds its own monotone reservations.
                descriptors: p
                    .limit("live_descriptors")?
                    .checked_sub(16)
                    .ok_or_else(|| self.refuse_resource())?,
                source_work: p.limit("observation_invocation_work")?,
            });
        }
        Ok(())
    }

    fn reserve_observation(
        &self,
        request: flow_model::observation::Reservation,
    ) -> Result<(), Error> {
        if !self.active.load(Ordering::Relaxed) {
            return Err(Error("INVALID_READ_OPERATION"));
        }
        self.check()?;
        let mut resources = self
            .observation_resources
            .lock()
            .map_err(|_| Error("CORRUPT_STORE"))?;
        let resources = resources.as_mut().ok_or(Error("INVALID_READ_OPERATION"))?;
        use flow_model::observation::Reservation;
        let (remaining, amount) = match request {
            Reservation::Memory(n) => (&mut resources.memory, n),
            Reservation::Staging(n) => (&mut resources.staging, n),
            Reservation::Descriptors(n) => (&mut resources.descriptors, n),
            Reservation::SourceWork(n) => (&mut resources.source_work, n),
        };
        let Some(next) = remaining.checked_sub(amount) else {
            return Err(self.latch_resource_exhaustion());
        };
        *remaining = next;
        Ok(())
    }

    fn admit_native_owned(&self, bytes: usize) -> Result<(), Error> {
        self.check()?;
        let mut resources = self
            .observation_resources
            .lock()
            .map_err(|_| Error("CORRUPT_STORE"))?;
        if let Some(resources) = resources.as_mut() {
            resources.memory = resources
                .memory
                .checked_sub(bytes)
                .ok_or_else(|| self.refuse_resource())?;
        }
        self.native_owned_bytes
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                used.checked_add(bytes)
            })
            .map_err(|_| self.refuse_resource())?;
        Ok(())
    }
}

pub(super) struct NativeLoad<'a>(&'a Allowance);
impl Drop for NativeLoad<'_> {
    fn drop(&mut self) {
        self.0
            .unbounded_native_loads
            .fetch_sub(1, Ordering::Relaxed);
    }
}

pub(in crate::workspace) struct Operation {
    state: Arc<State>,
    key: usize,
    outer: bool,
}

/// Identity of an existing invocation only, never a read/native authority or a
/// way to renew its meter. No State field or registry entry is installed.
pub(in crate::workspace) struct PureInvocationGuard {
    state: Weak<State>,
    connection: usize,
}

impl PureInvocationGuard {
    pub(super) fn new(state: Weak<State>, connection: usize) -> Self {
        Self { state, connection }
    }

    /// Weak immutable data owner only; no native check or allowance renewal.
    pub(in crate::workspace) fn profile_owner(&self) -> Option<Weak<OperationalProfile>> {
        self.state
            .upgrade()
            .map(|state| Arc::downgrade(&state.profile))
    }

    #[cfg(test)]
    pub(in crate::workspace) const fn fixed_backing_bytes() -> usize {
        std::mem::size_of::<State>() + 2 * std::mem::size_of::<usize>()
    }
    /// A bounded, nonfallible optional-computation guard. Native origin/root/
    /// cut/physical checks remain independent and run at their original points.
    pub(in crate::workspace) fn matches(&self, c: &Connection) -> bool {
        self.connection == key(c)
            && self
                .state
                .upgrade()
                .is_some_and(|state| state.allowance.invocation_live())
    }
}

pub(in crate::workspace) fn current_invocation_guard(
    c: &Connection,
) -> Result<PureInvocationGuard, Error> {
    let state = active(c).ok_or(Error("INVALID_READ_OPERATION"))?;
    state.check()?;
    Ok(PureInvocationGuard::new(Arc::downgrade(&state), key(c)))
}

impl Operation {
    pub(in crate::workspace) fn begin_at_root(
        c: &Connection,
        p: &OperationalProfile,
        root: &Root,
        started: Instant,
    ) -> Result<Self, Error> {
        let operation = Self::begin(c, p, started)?;
        bind_root(c, p, root)?;
        #[cfg(test)]
        crate::workspace::author_permission_controls::at_root_begin(c, p, root);
        Ok(operation)
    }
    pub(in crate::workspace) fn check(&self, connection: &Connection) -> Result<(), Error> {
        if self.key != key(connection) {
            return Err(Error("CORRUPT_STORE"));
        }
        if !self.state.allowance.invocation_live()
            || active(connection).is_none_or(|installed| !Arc::ptr_eq(&installed, &self.state))
        {
            return Err(Error("RESOURCE_LIMIT"));
        }
        self.state.step(1)
    }

    pub(in crate::workspace) fn begin(
        connection: &Connection,
        profile: &OperationalProfile,
        started: Instant,
    ) -> Result<Self, Error> {
        if let Some(state) = active(connection) {
            state.check()?;
            if state.profile_id != profile.profile_id
                || (state.cohort_bound.load(Ordering::Relaxed)
                    && !same_profile(&state.profile, profile))
            {
                return Err(Error("PROFILE_CONFLICT"));
            }
            return Ok(Self {
                state,
                key: key(connection),
                outer: false,
            });
        }
        let deadline = started
            .checked_add(Duration::from_millis(
                u64::try_from(profile.limit("reader_lifetime_ms")?)
                    .map_err(|_| Error("RESOURCE_LIMIT"))?,
            ))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        let state = Arc::new(State::new(connection, profile, deadline)?);
        state.check()?;
        let meter = Arc::clone(&state);
        connection
            .progress_handler(1, Some(move || meter.allowance.sqlite_interrupt()))
            .map_err(db_error)?;
        ACTIVE.with(|map| {
            map.borrow_mut()
                .insert(key(connection), Arc::downgrade(&state))
        });
        Ok(Self {
            state,
            key: key(connection),
            outer: true,
        })
    }
    /// Only a newly created outer operation cloned this exact offered profile.
    /// Borrowing it avoids equal-field comparisons without a new owner or proof.
    /// Nested callers must keep their offered profile: before cohort binding,
    /// begin() deliberately defers some effective-field conflict checks.
    pub(in crate::workspace) fn created_profile(&self) -> Option<&OperationalProfile> {
        self.outer.then_some(self.state.profile.as_ref())
    }

    /// The error a caller reports while this operation stays open. As in
    /// [`Self::finish`], the operation's own bound takes precedence: when its
    /// meter interrupts a SQLite step, SQLite reports `SQLITE_INTERRUPT`,
    /// which [`db_error`] cannot tell from an I/O failure.
    pub(in crate::workspace) fn bound(&self, error: Error) -> Error {
        self.state.check().err().unwrap_or(error)
    }

    pub(in crate::workspace) fn finish<T>(
        self,
        connection: &Connection,
        result: Result<T, Error>,
    ) -> Result<T, Error> {
        let bounded = self.state.check();
        if self.key != key(connection) {
            return Err(Error("CORRUPT_STORE"));
        }
        if self.outer {
            connection
                .progress_handler(0, None::<fn() -> bool>)
                .map_err(db_error)?;
        }
        bounded?;
        result
    }
}
impl Drop for Operation {
    fn drop(&mut self) {
        if self.outer {
            // Also makes an installed callback inert during panic unwinding.
            self.state.allowance.retire();
            clear_context_cache(&self.state);
            ACTIVE.with(|map| map.borrow_mut().remove(&self.key));
            #[cfg(test)]
            EXPIRE_NATIVE_PHASE.with(|remaining| {
                if remaining.get().is_some_and(|(owner, _)| owner == self.key) {
                    remaining.set(None);
                }
            });
        }
    }
}

pub(in crate::workspace) fn step(connection: &Connection, units: usize) -> Result<(), Error> {
    if let Some(state) = active(connection) {
        state.step(units)?;
    }
    Ok(())
}

/// Refuse a manual resource admission without fabricating a work debit. Retain
/// an earlier failure/deadline and latch the active pre-commit read operation.
/// Commit handoff keeps its existing semantics; outside a read this is local.
pub(in crate::workspace) fn resource_limit(connection: &Connection) -> Error {
    active(connection).map_or(Error("RESOURCE_LIMIT"), |state| {
        state.allowance.refuse_resource()
    })
}

/// Choose an optional implementation only when its complete fallback fits. This
/// grants no credit or authority and never refuses: an absent/short operation
/// must take the original path, which retains its ordinary errors and debits.
#[cfg(test)]
pub(in crate::workspace) fn work_available(connection: &Connection, units: usize) -> bool {
    active(connection).is_some_and(|state| state.allowance.work_available(units))
}

/// Reuse this operation's exact meter/deadline on a private scratch connection.
/// The callback carries no writer authority and creates no independent budget.
pub(in crate::workspace) fn scratch_meter(
    connection: &Connection,
) -> Result<crate::expansion_spool::SharedMeter, Error> {
    let state = active(connection).ok_or(Error("INVALID_READ_OPERATION"))?;
    Ok(inherited_meter(state))
}

fn inherited_meter(state: Arc<State>) -> crate::expansion_spool::SharedMeter {
    Arc::new(move |units| state.allowance.step(units))
}

/// Join observation work to the active connection's lifetime, not to a call or
/// proof cut. Previously exported native memo/output envelopes are a monotone
/// debt, including evicted trees and outputs still held by the caller.
pub(in crate::workspace) fn observation_budget(
    c: &Connection,
    p: &OperationalProfile,
) -> Result<flow_model::observation::Budget, Error> {
    let state = active(c).ok_or(Error("INVALID_READ_OPERATION"))?;
    state.check()?;
    if !same_profile(&state.profile, p) {
        return Err(Error("INVALID_READ_OPERATION"));
    }
    if state.allowance.has_unbounded_native_memory()
        || state.cohort_depth.load(Ordering::Relaxed) != 0
    {
        return Err(state.allowance.refuse_resource());
    }
    #[cfg(test)]
    OBSERVATION_JOINED_COHORT.set(state.cohort_bound.load(Ordering::Relaxed));
    state.allowance.join_observations(p)?;
    // Each nested budget owns callback allocations even though it shares every
    // counter. Admit those before allocating them; dropping a budget is no refund.
    state.allowance.admit_native_owned(1024)?;
    let reserve = Arc::clone(&state);
    flow_model::observation::Budget::with_shared_resources(
        p,
        inherited_meter(Arc::clone(&state)),
        Arc::new(move |request| reserve.allowance.reserve_observation(request)),
        Arc::clone(&state.allowance.resource_owner),
    )
}

pub(in crate::workspace) fn check_observation_budget(
    c: &Connection,
    b: &flow_model::observation::Budget,
) -> Result<(), Error> {
    let state = active(c).ok_or(Error("INVALID_READ_OPERATION"))?;
    state.check()?;
    if !b.has_resource_owner(&state.allowance.resource_owner) {
        return Err(Error("INVALID_READ_OPERATION"));
    }
    Ok(())
}

#[cfg(test)]
pub(in crate::workspace) fn observation_memory_remaining(c: &Connection) -> usize {
    active(c)
        .unwrap()
        .allowance
        .observation_resources
        .lock()
        .unwrap()
        .as_ref()
        .unwrap()
        .memory
}

#[cfg(test)]
thread_local! {
    static OBSERVATION_JOINED_COHORT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

#[cfg(test)]
pub(in crate::workspace) fn take_observation_cohort_join() -> bool {
    OBSERVATION_JOINED_COHORT.replace(false)
}

#[cfg(test)]
pub(in crate::workspace) fn observation_composition_usage(
    c: &Connection,
) -> (usize, usize, Option<usize>, usize, bool) {
    let state = active(c).unwrap();
    let memory = state
        .allowance
        .observation_resources
        .lock()
        .unwrap()
        .as_ref()
        .map(|r| r.memory);
    (
        state.allowance.remaining.load(Ordering::Relaxed),
        state.allowance.native_owned_bytes.load(Ordering::Relaxed),
        memory,
        state.cohort_depth.load(Ordering::Relaxed),
        state.cohort_bound.load(Ordering::Relaxed),
    )
}

/// Account a native owned envelope before copying it. Before the first
/// observation entry this records debt; afterwards it debits the same pool.
pub(in crate::workspace) fn native_owned_memory(c: &Connection, bytes: usize) -> Result<(), Error> {
    let Some(state) = active(c) else {
        return Ok(());
    };
    state.allowance.admit_native_owned(bytes)
}

#[cfg(test)]
pub(in crate::workspace) fn scratch_remaining_probe(
    connection: &Connection,
) -> Box<dyn Fn() -> usize> {
    let state = active(connection).expect("test owns inherited operation");
    Box::new(move || state.allowance.remaining.load(Ordering::Relaxed))
}

/// Check the inherited operation on both sides of a native authentication phase.
/// This does not charge proportional work or interrupt the phase itself. Like
/// `step`, it adds no operation or deadline when called outside an active read.
pub(in crate::workspace) fn native_phase<T>(
    connection: &Connection,
    phase: impl FnOnce() -> Result<T, Error>,
) -> Result<T, Error> {
    step(connection, 0)?;
    let result = phase();
    #[cfg(test)]
    expire_native_phase_for_test(connection);
    step(connection, 0)?;
    result
}

#[cfg(test)]
thread_local! {
    static EXPIRE_NATIVE_PHASE: std::cell::Cell<Option<(usize, usize)>> = const { std::cell::Cell::new(None) };
}

#[cfg(test)]
pub(in crate::workspace) fn expire_after_native_phase(connection: &Connection, phases: usize) {
    assert!(phases > 0);
    assert!(active(connection).is_some());
    EXPIRE_NATIVE_PHASE.with(|remaining| remaining.set(Some((key(connection), phases))));
}

#[cfg(test)]
pub(super) fn expire_native_phase_for_test(connection: &Connection) {
    let expire = EXPIRE_NATIVE_PHASE.with(|remaining| match remaining.get() {
        Some((owner, _)) if owner != key(connection) => false,
        Some((_, 1)) => {
            remaining.set(None);
            true
        }
        Some((owner, count)) => {
            remaining.set(Some((owner, count - 1)));
            false
        }
        None => false,
    });
    if expire {
        let state = active(connection).expect("phase expiry control owns an operation");
        // Change only this allowance's clock sample. The normal post-phase
        // deadline check must still discover and latch the error.
        state
            .allowance
            .advance_clock_to_deadline
            .store(true, Ordering::Relaxed);
    }
}

/// Deterministic elapsed deadline for an already active operation: change only
/// this allowance's clock sample to its opening-anchored deadline. The ordinary
/// next check must still discover and latch `ARTIFACT_DEADLINE`.
#[cfg(test)]
pub(in crate::workspace) fn advance_clock_to_deadline_for_test(connection: &Connection) {
    let state = active(connection).expect("test owns a native read operation");
    assert!(state.allowance.failure().is_none());
    state
        .allowance
        .advance_clock_to_deadline
        .store(true, Ordering::Relaxed);
}

#[cfg(test)]
pub(in crate::workspace) fn remaining_work(connection: &Connection) -> usize {
    active(connection)
        .expect("test owns a native read operation")
        .allowance
        .remaining
        .load(Ordering::Relaxed)
}

#[cfg(test)]
pub(super) fn set_remaining_work_for_test(connection: &Connection, remaining: usize) {
    active(connection)
        .expect("test owns a native read operation")
        .allowance
        .remaining
        .store(remaining, Ordering::Relaxed);
}

#[cfg(test)]
pub(in crate::workspace) fn latch_artifact_deadline_for_test(connection: &Connection) {
    let state = active(connection).expect("test owns a native read operation");
    assert!(state.allowance.failure().is_none());
    state.allowance.stop(Failure::Deadline);
}

#[cfg(test)]
pub(super) fn native_phase_expiry_for_test() -> Option<(usize, usize)> {
    EXPIRE_NATIVE_PHASE.get()
}

#[cfg(test)]
pub(super) fn operation_failure(connection: &Connection) -> Option<Error> {
    active(connection).unwrap().allowance.failure()
}

/// Final read/proposal admissibility precedes the irreversible commit attempt.
/// SQLite may call progress handlers after committing. From this handoff onward
/// preserve the writer's durable receipt/IO outcome, never invent a late refusal.
pub(in crate::workspace) fn commit_handoff(connection: &Connection) -> Result<(), Error> {
    if let Some(state) = active(connection) {
        state.allowance.handoff()?;
    }
    Ok(())
}
