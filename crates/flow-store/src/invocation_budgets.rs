//! Durable invocation budgets and capability-fenced initial-owner execution.
use super::*;
use flow_model::invocation_budget::{BOUND_CLOCK_KIND, ClockObservation, InvocationPolicy};
use std::io::Read;
use std::time::{Duration, Instant};

/// Owned, nonserializable deadline monitor for an already-authenticated initial
/// segment. This carries no writer, admission or execution permission.
pub struct InvocationDeadline {
    anchor: ClockObservation,
    start: ClockObservation,
    index: u64,
    policy: Value,
    deadline_lower_ms: u64,
    profile: OperationalProfile,
}

impl InvocationDeadline {
    pub(super) fn from_initial_budget(
        p: &OperationalProfile,
        budget: &Value,
    ) -> Result<Self, Error> {
        let policy = InvocationPolicy::parse(&budget["policy"], p)?;
        let anchor = ClockObservation::parse(&budget["anchor"], p)?;
        if policy.intend(&anchor)? != *budget {
            return Err(Error("CORRUPT_STORE"));
        }
        let deadline_lower_ms = flow_model::worker::unsigned(
            budget["segment_deadline_lower_ms"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?,
        )?;
        Ok(Self {
            anchor: anchor.clone(),
            start: anchor,
            index: 1,
            policy: policy.declaration().clone(),
            deadline_lower_ms,
            profile: p.clone(),
        })
    }
    fn check_observation(&self, now: &ClockObservation) -> Result<u64, Error> {
        InvocationPolicy::parse(&self.policy, &self.profile)?.current_segment_remaining_ms(
            &self.anchor,
            &self.start,
            now,
            self.index,
            self.deadline_lower_ms,
        )
    }

    /// Reobserve boottime, including suspend, rather than treating a monotonic
    /// Instant conversion as enduring authority. The returned Instant is only a
    /// conservative local polling bound; callers must keep checking this monitor.
    pub fn check(&self) -> Result<Instant, Error> {
        self.check_with(|| observe(&self.profile))
    }

    fn check_with(
        &self,
        observation: impl FnOnce() -> Result<ClockObservation, Error>,
    ) -> Result<Instant, Error> {
        let captured = Instant::now();
        let remaining = self.check_observation(&observation()?)?;
        let deadline = captured
            .checked_add(Duration::from_millis(remaining))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        if Instant::now() >= deadline {
            return Err(Error("INVOCATION_SEGMENT_EXPIRED"));
        }
        Ok(deadline)
    }
}

fn bounded_proc(path: &str) -> Result<String, Error> {
    let mut bytes = Vec::new();
    std::fs::File::open(path)
        .map_err(|_| Error("INVOCATION_CLOCK_UNAVAILABLE"))?
        .take(257)
        .read_to_end(&mut bytes)
        .map_err(|_| Error("INVOCATION_CLOCK_UNAVAILABLE"))?;
    if bytes.len() > 256 {
        return Err(Error("RESOURCE_LIMIT"));
    }
    String::from_utf8(bytes).map_err(|_| Error("INVALID_INVOCATION_CLOCK"))
}

fn time_namespace(name: &str) -> Result<String, Error> {
    let path = std::fs::read_link(name).map_err(|_| Error("INVOCATION_CLOCK_UNAVAILABLE"))?;
    let text = path.to_str().ok_or(Error("INVALID_INVOCATION_CLOCK"))?;
    if text.len() > 64 {
        return Err(Error("RESOURCE_LIMIT"));
    }
    Ok(text.to_owned())
}

fn domain() -> Result<(String, String, String), Error> {
    let current = time_namespace("/proc/self/ns/time")?;
    let children = time_namespace("/proc/self/ns/time_for_children")?;
    if current != children {
        return Err(Error("INVOCATION_CLOCK_DOMAIN_MISMATCH"));
    }
    Ok((
        current,
        children,
        bounded_proc("/proc/self/timens_offsets")?,
    ))
}

/// The bound boottime observation every invocation budget and segment check
/// takes. Outside tests this is exactly the native `/proc` observation; under
/// `cfg(test)` a fixture may hold it fixed with [`frozen_clock::freeze`].
pub(super) fn observe(p: &OperationalProfile) -> Result<ClockObservation, Error> {
    #[cfg(test)]
    return frozen_clock::observe(|| observe_native(p));
    #[cfg(not(test))]
    observe_native(p)
}

/// Test-only fixed invocation clock.
///
/// Fixtures that prove rows, bytes, rollback and refusals under a genuine
/// bound-clock invocation policy must not depend on how much real boottime
/// their many proof phases take: on a loaded host a 10 s segment passed
/// between acquisition and a later admission. While a [`Frozen`] guard lives,
/// this thread's first observation is the real native one and every later
/// observation repeats it, so the budget never elapses on its own. Expiry
/// oracles stay explicit: a moved observation before commit, or [`advance`]
/// in place of sleeping past a budget.
#[cfg(test)]
pub(crate) mod frozen_clock {
    use super::{ClockObservation, Error, OperationalProfile};
    use std::cell::RefCell;

    thread_local! {
        static FROZEN: RefCell<Option<Option<ClockObservation>>> = const { RefCell::new(None) };
    }

    pub(super) fn observe(
        native: impl FnOnce() -> Result<ClockObservation, Error>,
    ) -> Result<ClockObservation, Error> {
        FROZEN.with_borrow_mut(|frozen| match frozen {
            None => native(),
            Some(Some(held)) => Ok(held.clone()),
            Some(slot) => {
                let held = native()?;
                *slot = Some(held.clone());
                Ok(held)
            }
        })
    }

    /// Hold this thread's invocation clock at its next native observation until
    /// the guard drops.
    #[must_use]
    pub(crate) fn freeze() -> Frozen {
        Frozen(FROZEN.replace(Some(None)))
    }

    /// Move this thread's held observation forward by `ms`, as real boottime
    /// would pass during a sleep or suspend. Replaces sleeping past a budget:
    /// every later check sees exactly this much elapsed, whatever the load.
    /// The bound clock has centisecond resolution, so `ms` is a multiple of 10.
    pub(crate) fn advance(ms: u64, p: &OperationalProfile) {
        assert_eq!(ms % 10, 0, "the bound clock has centisecond resolution");
        FROZEN.with_borrow_mut(|frozen| {
            let held = frozen
                .as_mut()
                .and_then(Option::as_mut)
                .expect("advance needs a frozen clock that has observed");
            *held = super::advanced(held, ms, p).unwrap();
        });
    }

    pub(crate) struct Frozen(Option<Option<ClockObservation>>);

    impl Drop for Frozen {
        fn drop(&mut self) {
            FROZEN.set(self.0.take());
        }
    }
}

/// The observation moved forward by `ms`, as real boottime would pass.
#[cfg(any(test, feature = "invocation-clock-fixture"))]
fn advanced(
    held: &ClockObservation,
    ms: u64,
    p: &OperationalProfile,
) -> Result<ClockObservation, Error> {
    let mut raw = held.observation().clone();
    for bound in ["lower_bound_ms", "upper_bound_ms"] {
        let moved = flow_model::worker::unsigned(
            raw[bound]
                .as_str()
                .ok_or(Error("INVALID_INVOCATION_CLOCK"))?,
        )?
        .checked_add(ms)
        .ok_or(Error("RESOURCE_LIMIT"))?;
        raw[bound] = moved.to_string().into();
    }
    ClockObservation::parse(&raw, p)
}

/// Fixture-only external advance of the bound invocation clock.
///
/// A process-level proof whose subject is an invocation segment expiring while
/// a builder or task child runs cannot hold real boottime, and racing a short
/// real segment against child start-up fails on a loaded host before the child
/// is in its I/O. A fixture driver that names a file with [`advance_from`]
/// has every later observation in its process moved forward by the decimal
/// milliseconds that file holds (zero while it is absent), so the test expires
/// the segment by writing the file once it has observed the child in its I/O.
/// Only builds that enable `invocation-clock-fixture` (flow-runtime's
/// examples, through its dev-dependency) contain this, and it is inert until a
/// fixture driver calls [`advance_from`]; no product command calls it.
#[cfg(feature = "invocation-clock-fixture")]
pub mod invocation_clock_fixture {
    use super::{ClockObservation, Error, OperationalProfile};
    use std::{io::Read, path::PathBuf, sync::OnceLock};

    static ADVANCE: OnceLock<PathBuf> = OnceLock::new();

    /// Hold this process's reader-lifetime and owner-deadline clock (see
    /// `deadline_clock::fixture_hold`), for a fixture step whose oracle is
    /// not elapsed time. The invocation clock advance above is unaffected.
    pub fn hold_owner_clock() {
        #[cfg(not(test))]
        crate::deadline_clock::fixture_hold::hold();
    }

    /// Take this process's clock advance from `path` from now on.
    pub fn advance_from(path: PathBuf) -> Result<(), Error> {
        ADVANCE
            .set(path)
            .map_err(|_| Error("INVALID_INVOCATION_CLOCK"))
    }

    pub(super) fn apply(
        observed: ClockObservation,
        p: &OperationalProfile,
    ) -> Result<ClockObservation, Error> {
        let Some(path) = ADVANCE.get() else {
            return Ok(observed);
        };
        let mut text = String::new();
        match std::fs::File::open(path) {
            Ok(file) => {
                file.take(32)
                    .read_to_string(&mut text)
                    .map_err(|_| Error("INVOCATION_CLOCK_UNAVAILABLE"))?;
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(observed),
            Err(_) => return Err(Error("INVOCATION_CLOCK_UNAVAILABLE")),
        }
        let ms: u64 = text
            .trim()
            .parse()
            .map_err(|_| Error("INVALID_INVOCATION_CLOCK"))?;
        // The bound clock has centisecond resolution.
        if !ms.is_multiple_of(10) {
            return Err(Error("INVALID_INVOCATION_CLOCK"));
        }
        super::advanced(&observed, ms, p)
    }
}

fn observe_native(p: &OperationalProfile) -> Result<ClockObservation, Error> {
    let observed = observe_proc(p)?;
    #[cfg(feature = "invocation-clock-fixture")]
    return invocation_clock_fixture::apply(observed, p);
    #[cfg(not(feature = "invocation-clock-fixture"))]
    Ok(observed)
}

fn observe_proc(p: &OperationalProfile) -> Result<ClockObservation, Error> {
    if !cfg!(target_os = "linux") {
        return Err(Error("UNSUPPORTED_INVOCATION_CLOCK"));
    }
    let boot = bounded_proc("/proc/sys/kernel/random/boot_id")?;
    let (namespace, children, offsets) = domain()?;
    let uptime = bounded_proc("/proc/uptime")?;
    if boot != bounded_proc("/proc/sys/kernel/random/boot_id")?
        || (namespace.clone(), children.clone(), offsets.clone()) != domain()?
    {
        return Err(Error("INVOCATION_CLOCK_DOMAIN_MISMATCH"));
    }
    ClockObservation::from_bound_linux_proc(&boot, &namespace, &children, &offsets, &uptime, p)
}

pub(super) fn contracts(
    c: &Connection,
    p: &OperationalProfile,
) -> Result<read_operation::ReadValue, Error> {
    read_operation::memo_prepared(c, "invocation-genesis-contract-proof", || {
        let workspace: String = c
            .query_row(
                "SELECT workspace_id FROM workspace_header WHERE singleton=1",
                [],
                |r| r.get(0),
            )
            .map_err(db_error)?;
        let genesis = file_outputs::read_fact(c, p, 1, "WORKSPACE_INITIALIZED", &workspace)?;
        let mut proof = object!({"record_contracts":{"required_contracts":{}}});
        for name in [
            crate::storage_format::INVOCATION_BUDGET,
            crate::storage_format::INVOCATION_CLOCK_DOMAIN,
            crate::storage_format::INVOCATION_EXECUTION,
            crate::storage_format::INVOCATION_RECOVERY,
            crate::storage_format::INVOCATION_MAPPED_RECOVERY,
            crate::storage_format::INVOCATION_CANCEL_RECOVERY,
            crate::storage_format::CLOSED_FINALIZATION_RECOVERY,
            crate::storage_format::TASK_UNKNOWN_RECONCILIATION,
            crate::storage_format::TASK_PROPOSAL_RETENTION,
            crate::storage_format::TASK_RETAINED_PUBLICATION,
            crate::storage_format::SOURCE_FINALIZATION_RECOVERY,
            crate::storage_format::SOURCE_INVOCATION_EXECUTION,
            crate::storage_format::SOURCE_INVOCATION_RECOVERY,
            crate::storage_format::SOURCE_INTENTION_RECOVERY,
        ] {
            if let Some(version) = genesis["record_contracts"]["required_contracts"].get(name) {
                proof["record_contracts"]["required_contracts"][name] = version.clone();
            }
        }
        let bytes = canonical(&proof, p)?.len();
        Ok(Some(read_operation::ReadValue::with_size_bound(
            proof, bytes,
        )))
    })?
    .ok_or(Error("CORRUPT_STORE"))
}

fn require(c: &Connection, p: &OperationalProfile, bound_clock: bool) -> Result<(), Error> {
    let genesis = contracts(c, p)?;
    if genesis["record_contracts"]["required_contracts"]
        .get(crate::storage_format::INVOCATION_BUDGET)
        != Some(&object!(1))
    {
        return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
    }
    if bound_clock
        && genesis["record_contracts"]["required_contracts"]
            .get(crate::storage_format::INVOCATION_CLOCK_DOMAIN)
            != Some(&object!(1))
    {
        return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
    }
    Ok(())
}

pub(super) fn prepare(
    c: &Connection,
    p: &OperationalProfile,
    command: &Value,
) -> Result<Option<Value>, Error> {
    let Some(policy) = policy_for_command(command, p)? else {
        return Ok(None);
    };
    if policy.declaration()["clock_kind"] != BOUND_CLOCK_KIND {
        return Err(Error("UNSUPPORTED_INVOCATION_CLOCK"));
    }
    require(c, p, true)?;
    if policy.permits_recovery() {
        invocation_segments::require(c, p)?;
    }
    let clock = read_operation::native_phase(c, || observe(p))?;
    Ok(Some(policy.intend(&clock)?))
}

pub(super) fn policy_for_command<'a>(
    command: &'a Value,
    p: &OperationalProfile,
) -> Result<Option<InvocationPolicy<'a>>, Error> {
    let Some(raw) = command["arguments"].get("invocation_policy") else {
        return Ok(None);
    };
    if ["reuse_eligible", "partition", "task_partitions"]
        .iter()
        .any(|field| command["arguments"].get(field).is_some())
    {
        return Err(Error("UNSUPPORTED_INVOCATION_BUDGET"));
    }
    InvocationPolicy::parse(raw, p).map(Some)
}

#[cfg(test)]
pub(super) fn verify(
    c: &Connection,
    p: &OperationalProfile,
    initial: &WorkflowInitialView,
) -> Result<(), Error> {
    verify_initial_parts(
        c,
        p,
        &initial["command"],
        &initial["construction"]["definition"],
        initial.get("invocation_budget").map(json::FieldRead::Value),
        initial.get("invocation_origin").map(json::FieldRead::Value),
    )
}

/// Explicit DATA inputs for the deferred initial reader. Command/Definition are
/// the caller's already validated request and independently authenticated native
/// construction, not candidate references or a replacement initial authority.
pub(super) fn verify_initial_parts(
    c: &Connection,
    p: &OperationalProfile,
    command: &Value,
    definition: &Value,
    budget: Option<json::FieldRead<'_>>,
    origin: Option<json::FieldRead<'_>>,
) -> Result<(), Error> {
    if definition["payload"]["keyed_expansions"]["format_version"] == 2 {
        require_generation_policy_read(p, command, budget)?;
    }
    let inherited = source_invocations::inherited(c, p, command)?;
    if let Some((expected_budget, expected_origin)) = inherited {
        if !json::indexed_matches(budget, &expected_budget)?
            || !json::optional_equals(origin, Some(json::FieldRead::Value(&expected_origin)))?
        {
            return Err(Error("CORRUPT_STORE"));
        }
    } else if origin.is_some() {
        return Err(Error("CORRUPT_STORE"));
    }
    let Some(policy) = policy_for_command(command, p)? else {
        return Ok(());
    };
    require(c, p, policy.declaration()["clock_kind"] == BOUND_CLOCK_KIND)?;
    if policy.permits_recovery() {
        invocation_segments::require(c, p)?;
    }
    let anchor = ClockObservation::parse_read(budget_anchor(budget)?, p)?;
    if !json::indexed_matches(budget, &policy.intend(&anchor)?)? {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(())
}

/// Verify the original native budget, never observe a replacement clock on a
/// reader, replay or inherited SOURCE intention. Generic V1 absence stays valid.
pub(super) fn require_generation_policy(
    p: &OperationalProfile,
    command: &Value,
    budget: Option<&Value>,
) -> Result<(), Error> {
    require_generation_policy_read(p, command, budget.map(json::FieldRead::Value))
}

pub(super) fn require_generation_policy_read(
    p: &OperationalProfile,
    command: &Value,
    budget: Option<json::FieldRead<'_>>,
) -> Result<(), Error> {
    let policy = policy_for_command(command, p)?.ok_or(Error("UNSUPPORTED_INVOCATION_BUDGET"))?;
    if !policy.permits_recovery() || policy.declaration()["clock_kind"] != BOUND_CLOCK_KIND {
        return Err(Error("UNSUPPORTED_INVOCATION_BUDGET"));
    }
    let budget = budget.ok_or(Error("CORRUPT_STORE"))?;
    let anchor_field = budget_anchor(Some(budget))?;
    let anchor = ClockObservation::parse_read(anchor_field, p)?;
    if !json::indexed_matches(anchor_field.member("kind")?, &object!(BOUND_CLOCK_KIND))?
        || !budget.equals_value(&policy.intend(&anchor)?)?
    {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(())
}

fn budget_anchor(budget: Option<json::FieldRead<'_>>) -> Result<json::FieldRead<'_>, Error> {
    Ok(match budget {
        Some(budget) => budget
            .member("anchor")?
            .unwrap_or(json::FieldRead::Value(&Value::Null)),
        None => json::FieldRead::Value(&Value::Null),
    })
}

pub(super) fn require_execution(c: &Connection, p: &OperationalProfile) -> Result<(), Error> {
    let genesis = contracts(c, p)?;
    if genesis["record_contracts"]["required_contracts"]
        .get(crate::storage_format::INVOCATION_EXECUTION)
        != Some(&object!(1))
    {
        return Err(Error("INVOCATION_SEGMENT_AUTHORITY_REQUIRED"));
    }
    Ok(())
}

pub(super) fn initial_reference(
    initial: &WorkflowInitialView,
    p: &OperationalProfile,
) -> Result<Value, Error> {
    if initial["invocation_budget"]["anchor"]["kind"] != BOUND_CLOCK_KIND
        || initial["invocation_budget"]["segments_used"] != "1"
    {
        return Err(Error("UNSUPPORTED_INVOCATION_CLOCK"));
    }
    Ok(
        object!({"kind":"INITIAL_INVOCATION_SEGMENT:1","workflow_id":initial["command"]["command_id"],
        "workflow_sequence":initial["committed_sequence"],"owner_generation":initial["owner_generation"],
        "segment_index":"1","budget_digest":identity::blob_digest(&canonical(&initial["invocation_budget"],p)?)}),
    )
}

pub(super) fn initial_deadline(
    c: &Connection,
    p: &OperationalProfile,
    initial: &WorkflowInitialView,
    owner: &OwnerStamp,
) -> Result<InvocationDeadline, Error> {
    initial_deadline_with_history(c, p, initial, owner, None)
}

pub(super) fn initial_deadline_with_history(
    c: &Connection,
    p: &OperationalProfile,
    initial: &WorkflowInitialView,
    owner: &OwnerStamp,
    history: Option<&workflows::ValidatedHistory>,
) -> Result<InvocationDeadline, Error> {
    initial_deadline_parts(c, p, initial, owner, history).map(|(deadline, _)| deadline)
}

/// Scope and its live monitor consume the same authenticated segment. This does
/// not retain a segment outside its immediate history/SQL interval.
pub(super) fn initial_deadline_with_scope<'a>(
    c: &Connection,
    p: &OperationalProfile,
    initial: &WorkflowInitialView,
    owner: &OwnerStamp,
    history: &'a workflows::ValidatedHistory,
) -> Result<(InvocationDeadline, std::borrow::Cow<'a, Value>), Error> {
    initial_deadline_parts(c, p, initial, owner, Some(history))
}

fn initial_deadline_parts<'a>(
    c: &Connection,
    p: &OperationalProfile,
    initial: &WorkflowInitialView,
    owner: &OwnerStamp,
    history: Option<&'a workflows::ValidatedHistory>,
) -> Result<(InvocationDeadline, std::borrow::Cow<'a, Value>), Error> {
    require_execution(c, p)?;
    initial_reference(initial, p)?;
    let segment = if let Some(history) = history {
        history.current_segment(c, p, initial, owner)?
    } else {
        std::borrow::Cow::Owned(invocation_segments::current(c, p, initial, owner)?)
    };
    let (start, index, lower, reference) = match segment {
        std::borrow::Cow::Owned(segment) => (
            segment.start,
            segment.index,
            segment.deadline,
            std::borrow::Cow::Owned(segment.reference),
        ),
        std::borrow::Cow::Borrowed(segment) => {
            read_operation::copy_value(c, p, segment.start.observation(), 0)?;
            (
                segment.start.clone(),
                segment.index,
                segment.deadline,
                std::borrow::Cow::Borrowed(&segment.reference),
            )
        }
    };
    let deadline = deadline_from_observation(c, p, initial, start, index, lower)?;
    Ok((deadline, reference))
}

// The native chain has just been authenticated by this immediate consumer.
// Construct the original monitor once; check() still observes the live clock.
fn deadline_from_observation(
    c: &Connection,
    p: &OperationalProfile,
    initial: &WorkflowInitialView,
    start: ClockObservation,
    index: u64,
    deadline_lower_ms: u64,
) -> Result<InvocationDeadline, Error> {
    let policy = policy_for_command(&initial["command"], p)?.ok_or(Error("CORRUPT_STORE"))?;
    let anchor = ClockObservation::parse(&initial["invocation_budget"]["anchor"], p)?;
    let deadline = InvocationDeadline {
        anchor,
        start,
        index,
        policy: policy.declaration().clone(),
        deadline_lower_ms,
        profile: p.clone(),
    };
    read_operation::native_phase(c, || deadline.check())?;
    Ok(deadline)
}

pub(super) fn task_deadline(
    store: &Store<'_>,
    command: &Value,
    context: &Value,
) -> Result<Option<InvocationDeadline>, Error> {
    task_deadline_with_profile(store, command, context, store.profile)
}

pub(super) fn task_deadline_with_profile(
    store: &Store<'_>,
    command: &Value,
    context: &Value,
    profile: &OperationalProfile,
) -> Result<Option<InvocationDeadline>, Error> {
    task_deadline_with_history(store, command, context, profile, None)
}

pub(super) fn task_deadline_with_history(
    store: &Store<'_>,
    command: &Value,
    context: &Value,
    profile: &OperationalProfile,
    history: Option<&workflows::ValidatedHistory>,
) -> Result<Option<InvocationDeadline>, Error> {
    let Some(reference) = context["workflow_scope"].get("execution_segment") else {
        return Ok(None);
    };
    let workflow = command["arguments"]["workflow_id"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    // A standalone deadline read also authenticates construction history. Keep
    // the owning root available for exact captured blueprint bytes, just as in
    // admission/permission reads. Nested callers share their existing operation.
    let operation = read_operation::Operation::begin_at_root(
        &store.connection,
        profile,
        &store.root,
        std::time::Instant::now(),
    )?;
    let result = (|| {
        let initial = workflows::initial(&store.connection, profile, workflow)?
            .ok_or(Error("CORRUPT_STORE"))?;
        let (start, index, lower) = if let Some(history) = history {
            let segment =
                history.current_segment(&store.connection, profile, &initial, &store.stamp)?;
            if segment.reference != *reference {
                return Err(Error("CORRUPT_STORE"));
            }
            match segment {
                std::borrow::Cow::Owned(segment) => {
                    (segment.start, segment.index, segment.deadline)
                }
                std::borrow::Cow::Borrowed(segment) => {
                    read_operation::copy_value(
                        &store.connection,
                        profile,
                        segment.start.observation(),
                        0,
                    )?;
                    (segment.start.clone(), segment.index, segment.deadline)
                }
            }
        } else {
            let segment =
                invocation_segments::current(&store.connection, profile, &initial, &store.stamp)?;
            if segment.reference != *reference {
                return Err(Error("CORRUPT_STORE"));
            }
            (segment.start, segment.index, segment.deadline)
        };
        require_execution(&store.connection, profile)?;
        initial_reference(&initial, profile)?;
        deadline_from_observation(&store.connection, profile, &initial, start, index, lower)
            .map(Some)
    })();
    operation.finish(&store.connection, result)
}

/// Admission's final read consumer transfers the actual segment observation
/// into its live monitor. The history is destroyed before the write boundary.
pub(super) fn task_deadline_consuming_history(
    store: &Store<'_>,
    command: &Value,
    context: &Value,
    p: &OperationalProfile,
    history: Option<workflows::ValidatedHistory>,
) -> Result<Option<InvocationDeadline>, Error> {
    let Some(history) = history else {
        return task_deadline_with_profile(store, command, context, p);
    };
    let id = command["arguments"]["workflow_id"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    let initial = workflows::initial(&store.connection, p, id)?.ok_or(Error("CORRUPT_STORE"))?;
    if initial["command"]["arguments"]
        .get("invocation_policy")
        .is_none()
    {
        return task_deadline_with_history(store, command, context, p, Some(&history));
    }
    let segment = history.into_current_segment(&store.connection, p, &initial, &store.stamp)?;
    let reference = &context["workflow_scope"]["execution_segment"];
    if segment.reference != *reference {
        return Err(Error("CORRUPT_STORE"));
    }
    require_execution(&store.connection, p)?;
    initial_reference(&initial, p)?;
    deadline_from_observation(
        &store.connection,
        p,
        &initial,
        segment.start,
        segment.index,
        segment.deadline,
    )
    .map(Some)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn boottime_expiry_refuses_even_when_monotonic_time_has_not_advanced() {
        let p = flow_model::profile::parse(
            include_bytes!("../../../profiles/candidates/builder-linux.json"),
            true,
        )
        .unwrap();
        let clock = |text: &str| {
            ClockObservation::from_bound_linux_proc(
                "12345678-1234-1234-1234-123456789abc\n",
                "time:[1]",
                "time:[1]",
                "monotonic 0 0\nboottime 0 0\n",
                text,
                &p,
            )
            .unwrap()
        };
        let monitor = InvocationDeadline {
            anchor: clock("100.00 0.00\n"),
            start: clock("100.00 0.00\n"),
            index: 1,
            policy: object!({"version":1,"clock_kind":BOUND_CLOCK_KIND,"maximum_segments":"3","overall_deadline_ms":"30000","segment_deadline_ms":"10000"}),
            deadline_lower_ms: 110000,
            profile: p.clone(),
        };
        // Monotonic observation and derived polling deadline remain fixed while
        // the injected native clock advances as it would across system suspend.
        let polling_deadline = monitor.check_with(|| Ok(clock("101.00 0.00\n"))).unwrap();
        assert!(Instant::now() < polling_deadline);
        assert_eq!(
            monitor.check_with(|| Ok(clock("111.00 0.00\n"))),
            Err(Error("INVOCATION_SEGMENT_EXPIRED"))
        );
        assert!(Instant::now() < polling_deadline);
        assert!(matches!(
            monitor.check_with(|| Err(Error("INVOCATION_CLOCK_UNAVAILABLE"))),
            Err(Error("INVOCATION_CLOCK_UNAVAILABLE"))
        ));
    }
    #[test]
    fn writer_and_historical_reader_share_unsupported_combination_gate() {
        let p = flow_model::profile::parse(
            include_bytes!("../../../profiles/candidates/builder-linux.json"),
            true,
        )
        .unwrap();
        let command = object!({"arguments":{"invocation_policy":{"version":1,"clock_kind":flow_model::invocation_budget::CLOCK_KIND,
            "maximum_segments":"3","overall_deadline_ms":"30000","segment_deadline_ms":"10000"}}});
        assert!(policy_for_command(&command, &p).unwrap().is_some());
        for field in ["reuse_eligible", "partition", "task_partitions"] {
            let mut changed = command.clone();
            changed["arguments"][field] = object!(null);
            assert!(matches!(
                policy_for_command(&changed, &p),
                Err(Error("UNSUPPORTED_INVOCATION_BUDGET"))
            ));
        }
    }
}
