//! The worker loop. One coordinator thread owns the engine handle and issues
//! every store command; task bodies run on slot threads and never touch the
//! store. That split is the reserved capacity: completion, renewal, expiry
//! recovery and propagation cannot be starved by bodies.

use super::program::{
    AssetInputValue, Attempt, InputValue, Outcome, Program, Programs, Stop, StopReason, class,
};
use super::trace;
use super::{
    ExecError, ExecOptions, Exit, MaintenanceOutcome, RunState, RunStatus, STALL_GRACE, StallHook,
    WorkerReport, worker_note,
};
use flow_artifacts::{ArtifactError, Stores, input_report, place};
use flow_engine::Paced;
use flow_engine::generation::GenerationSettings;
use flow_engine::limits::Held;
use flow_engine::partition::RunSelection;
use flow_engine::{
    Admission, BodyStarted, Deferral, Engine, Envelope, Error, InputReport, Limits,
    MaintenanceClaim, Output, OutputSlices, PlanSpec, Selector, SlotContract, Status, Value,
};

/// A plan's partitioned assets by key.
type Bindings = std::collections::BTreeMap<String, flow_engine::partition::AssetPartitionSpec>;
use flow_model::identity::blob_digest;
use flow_model::native_lifecycle::AttemptReport;
use flow_model::native_task::{
    Fence, InvocationId, MAX_DISCOVERY_PAGE, MAX_LEASE_MS, OutcomeStatus, Recovery, Rejection,
    valid_key,
};
use flow_store_api::partitions::AssetInputState;
use flow_store_api::{
    CheckpointRow, CondemnedRow, CondemnedState, EdgeKind, MaintenanceKind, OutputRow,
    Representation, Store, StoreError,
};
use std::collections::HashMap;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::{Duration, Instant};

/// Expired attempts one control step settles.
pub const CONTROL_RECOVERIES: u32 = 32;
/// Propagation pages one control step drains.
pub const CONTROL_PROPAGATION: u32 = 8;
/// Reconcile pages one step examines.
const RECONCILE_PAGES: u32 = 16;
/// Control work runs at least this often while the worker is busy.
const CONTROL_INTERVAL: Duration = Duration::from_millis(250);
/// A followed run is looked at at least this often while the worker is busy.
const STATUS_INTERVAL: Duration = Duration::from_secs(1);
/// An idle resident worker reconciles one page this often.
const IDLE_RECONCILE: Duration = Duration::from_secs(1);
const MAX_RENEW_INTERVAL: Duration = Duration::from_secs(2);
/// A body is stopped this long before its absolute deadline, so its failure
/// is normally recorded while the lease, which never extends past the
/// deadline, still lives. Correctness does not depend on it: the store also
/// accepts the current fence's `deadline` failure after the lease the
/// deadline ended, and this worker never recovers such an attempt itself.
const DEADLINE_MARGIN: Duration = Duration::from_millis(200);
/// A drain requested in the deployment is noticed within this interval.
const DRAIN_CHECK: Duration = Duration::from_secs(1);
/// How often the loop raises its registration's `last_seen_at_ms`.
const HEARTBEAT: Duration = Duration::from_millis(flow_engine::WORKER_HEARTBEAT_MS as u64);
/// Attempts to record this incarnation's exit when the loop ends.
const EXIT_TRIES: u32 = 20;
/// The longest a resident worker holding `automation` goes between two
/// automation probes; it also wakes at the next due time.
const AUTOMATION_INTERVAL: Duration = Duration::from_secs(1);
/// How long stopped bodies get to acknowledge before the worker returns.
const STOP_GRACE: Duration = Duration::from_secs(5);
const MIN_IDLE: Duration = Duration::from_millis(1);
const VALUE_CACHE: usize = 1024;
/// Times a completion naming objects the sweep is removing is tried again.
const STORE_AGAIN_ROUNDS: u32 = 3;
/// The most commands one commit group carries (see [`Group`]). A group
/// holds the store's writer lock from its first write to its commit, so it
/// stays short: one pass's completions and claims, at most this many.
const GROUP_COMMANDS: usize = 16;

/// The commit group of one loop pass ([`Engine::group`]): the completions
/// of the bodies that finished and the claims they make possible share one
/// durable commit, on a store that groups (SQLite, whose writer lock is its
/// whole lock order). Nothing the group decided is acted on before it
/// commits: its claims are started, and its completions counted, only then.
#[derive(Default)]
struct Group {
    /// The store holds an open group for this worker.
    open: bool,
    /// Commands sent in the group.
    commands: usize,
    /// Completions the group accepted, with their outcome.
    accepted: Vec<(Envelope, OutcomeStatus)>,
    /// Claims the group admitted, each with the lease clock before it.
    claimed: Vec<(Admission, Instant)>,
}

struct Job {
    attempt: Attempt,
    program: Arc<dyn Program>,
    stop: Stop,
    /// External inputs, by position in `attempt.inputs`: read and verified
    /// on the slot thread before the body starts.
    fetch: Vec<(usize, OutputRow)>,
    /// External asset input slices, by position in `attempt.asset_inputs`.
    asset_fetch: Vec<(usize, OutputRow)>,
    /// The committed checkpoint of a re-entry, read and verified on the
    /// slot thread before the body starts.
    checkpoint: Option<CheckpointRow>,
    /// The codec contract of the task's checkpoint, when it declares one.
    checkpoint_contract: Option<String>,
    artifacts: Stores,
    limits: Limits,
    /// Whether outputs' schemas are observed (`generate.observed-schema`).
    observe: bool,
}

/// The encoded outputs of a successful body, placed inline or made durable
/// in the artifact store. Placement happens once, on the slot thread; the
/// coordinator only builds and retains the envelope.
enum Placed {
    Outputs(Vec<Output>),
    /// The checkpoint of a deferral, inline or durable in the artifact store.
    Checkpoint(Value),
    Undeclared,
    TooLarge,
    StoreFailed,
}

/// What a slot thread hands back for one job.
struct Done {
    attempt: String,
    outcome: Outcome,
    placed: Option<Placed>,
    /// Committed inputs whose bytes are missing or corrupt. Not empty means
    /// the body did not start and the attempt is returned, not failed.
    unavailable: Vec<InputReport>,
}

/// Writes that fail because the store did not answer are tried this often.
const PUT_TRIES: u32 = 3;

/// `observe`: whether each default-registry output's schema is observed
/// from its encoded bytes before placement ([`flow_engine::observed`]).
fn place_outputs(
    artifacts: &Stores,
    limits: &Limits,
    declared: &[SlotContract],
    outputs: Vec<(String, Vec<u8>)>,
    observe: bool,
) -> Placed {
    let default = observe.then(super::python::default_codec_contract);
    let mut placed = Vec::with_capacity(outputs.len());
    for (slot, bytes) in outputs {
        // A keyed slot carries instances `SLOT@KEY`, a plain one its name.
        let (base, key) = flow_engine::envelope::instance(&slot);
        let Some(declared) = declared
            .iter()
            .find(|known| known.slot == base && known.keyed == key.is_some())
            .filter(|_| flow_engine::envelope::valid_instance(&slot))
        else {
            return Placed::Undeclared;
        };
        if bytes.len() > limits.object_bytes {
            return Placed::TooLarge;
        }
        let observed = default
            .as_ref()
            .filter(|default| **default == declared.codec_contract)
            .and_then(|_| flow_engine::observed::observe(&bytes));
        let mut tries = 0;
        // `place` takes the bytes; they are kept only while a retry is possible.
        let output = loop {
            tries += 1;
            match place(
                artifacts.publication(),
                limits.inline_bytes,
                &slot,
                &declared.codec_contract,
                bytes.clone(),
            ) {
                Ok(output) => break output.with_observed(observed),
                Err(ArtifactError::Invalid(_)) => return Placed::TooLarge,
                Err(ArtifactError::Unreachable(_)) if tries < PUT_TRIES => {
                    thread::sleep(Duration::from_millis(200 * u64::from(tries)));
                }
                Err(_) => return Placed::StoreFailed,
            }
        };
        placed.push(output);
    }
    Placed::Outputs(placed)
}

/// Why a success's slot instances contradict its requested slices, or
/// `None`: a keyed instance of a key the run did not request (outside a
/// `reported` port), a required keyed slot missing a requested slice, an
/// empty report of a slot that also carries a value or of an undeclared
/// slot, or one instance reported twice.
fn slice_problem(
    envelope: &Envelope,
    declared: &[SlotContract],
    requested: &[OutputSlices],
) -> Option<&'static str> {
    let names = envelope
        .outputs
        .iter()
        .map(|output| output.slot.as_str())
        .chain(envelope.empty.iter().map(String::as_str));
    instance_problem(names, declared, requested)
}

/// [`slice_problem`] over the reported instance names: values, then empty.
fn instance_problem<'a>(
    names: impl IntoIterator<Item = &'a str>,
    declared: &[SlotContract],
    requested: &[OutputSlices],
) -> Option<&'static str> {
    use flow_engine::envelope::instance;
    let mut named = std::collections::BTreeSet::new();
    for name in names {
        if !named.insert(name) {
            return Some("the body reported one output slice twice");
        }
        let (slot, key) = instance(name);
        let Some(contract) = declared.iter().find(|contract| contract.slot == slot) else {
            return Some("the body reported an undeclared output slot");
        };
        if contract.keyed != key.is_some() {
            return Some("the body reported a partitioned output without its partition");
        }
        if let Some(key) = key {
            let port = requested.iter().find(|port| port.slot == slot);
            if !port.is_none_or(|port| port.reported || port.slices.iter().any(|s| s.key == key)) {
                return Some("the body returned a partition its run did not request");
            }
        }
    }
    for contract in declared.iter().filter(|c| c.keyed && c.required) {
        let Some(port) = requested.iter().find(|port| port.slot == contract.slot) else {
            continue;
        };
        if port.reported {
            continue;
        }
        let missing = port.slices.iter().any(|slice| {
            !named.contains(
                flow_engine::envelope::instance_name(&contract.slot, Some(&slice.key)).as_str(),
            )
        });
        if missing {
            return Some("the body did not return every requested partition (a value or EMPTY)");
        }
    }
    None
}

/// A checkpoint is placed like an output value: once, before the command.
fn place_checkpoint(artifacts: &Stores, limits: &Limits, contract: &str, bytes: Vec<u8>) -> Placed {
    let declared = [SlotContract {
        slot: CHECKPOINT_SLOT.into(),
        codec_contract: contract.to_owned(),
        required: true,
        keyed: false,
    }];
    let outputs = vec![(CHECKPOINT_SLOT.to_owned(), bytes)];
    match place_outputs(artifacts, limits, &declared, outputs, false) {
        Placed::Outputs(mut placed) => match placed.pop() {
            Some(output) => Placed::Checkpoint(output.value),
            None => Placed::Undeclared,
        },
        other => other,
    }
}

/// Only a name for the placement of a checkpoint; it is not an output slot.
const CHECKPOINT_SLOT: &str = "checkpoint";

fn run_job(job: Job) -> Done {
    let attempt = job.attempt.fence.attempt.clone();
    let span = trace::start();
    let done = run_job_traced(job);
    trace::end(span, "slot", Some(&attempt));
    done
}

fn run_job_traced(mut job: Job) -> Done {
    let attempt = job.attempt.fence.attempt.clone();
    let mut unavailable = Vec::new();
    let mut unreadable = false;
    for (index, row) in &job.fetch {
        match job.artifacts.value(row) {
            Ok(bytes) => job.attempt.inputs[*index].value = Some(bytes),
            Err(error) => match input_report(&job.attempt.inputs[*index].predecessor, &error) {
                Some(report) => unavailable.push(report),
                None => unreadable = true,
            },
        }
    }
    // An asset input slice may come from another run, whose output is no
    // predecessor of this one: bytes that cannot be read fail the attempt
    // before its body.
    for (index, row) in &job.asset_fetch {
        match job.artifacts.value(row) {
            Ok(bytes) => job.attempt.asset_inputs[*index].value = Some(bytes),
            Err(_) => unreadable = true,
        }
    }
    if unavailable.is_empty()
        && !unreadable
        && let Some(row) = &job.checkpoint
    {
        match job.artifacts.checkpoint(row) {
            Ok(bytes) => job.attempt.checkpoint = Some(bytes),
            // A re-entry never starts without its checkpoint. Its bytes
            // are not an input of the plan, so nothing is recorded against
            // an output: the attempt fails before its body.
            Err(_) => {
                return Done {
                    attempt,
                    outcome: Outcome::not_started(
                        class::CHECKPOINT_UNAVAILABLE,
                        "the committed checkpoint could not be read from its artifact store",
                    ),
                    placed: None,
                    unavailable,
                };
            }
        }
    }
    if !unavailable.is_empty() || unreadable {
        // Established before any task code. A proven fault of committed
        // bytes is returned and recorded; a store that did not answer
        // proves nothing and is an ordinary failure that did not start.
        return Done {
            attempt,
            outcome: Outcome::not_started(
                class::INPUT_UNAVAILABLE,
                "the bytes of an input could not be read from its artifact store",
            ),
            placed: None,
            unavailable,
        };
    }
    // Nothing of the body has run yet: a lease that already ended releases
    // the attempt unstarted instead of starting the body only to stop it.
    if job.stop.reason() == Some(StopReason::LeaseLost) {
        return Done {
            attempt,
            outcome: Outcome::LeaseEndedBeforeStart,
            placed: None,
            unavailable,
        };
    }
    let outcome = catch_unwind(AssertUnwindSafe(|| {
        job.program.run(&job.attempt, &job.stop)
    }))
    .unwrap_or_else(|_| Outcome::Failed {
        class: class::TASK.to_owned(),
        body_started: BodyStarted::Yes,
        report: worker_note("the task body panicked"),
    });
    match outcome {
        Outcome::Succeeded {
            outputs,
            report,
            checks,
            empty,
            capture,
            expanded,
        } => Done {
            attempt,
            placed: Some(place_outputs(
                &job.artifacts,
                &job.limits,
                &job.attempt.outputs,
                outputs,
                job.observe,
            )),
            outcome: Outcome::Succeeded {
                outputs: Vec::new(),
                report,
                checks,
                empty,
                capture,
                expanded,
            },
            unavailable,
        },
        Outcome::Deferred {
            delay_ms,
            checkpoint,
            report,
        } => Done {
            attempt,
            placed: job.checkpoint_contract.as_deref().map(|contract| {
                place_checkpoint(&job.artifacts, &job.limits, contract, checkpoint)
            }),
            outcome: Outcome::Deferred {
                delay_ms,
                checkpoint: Vec::new(),
                report,
            },
            unavailable,
        },
        outcome => Done {
            attempt,
            outcome,
            placed: None,
            unavailable,
        },
    }
}

/// Whether the lease of `running` ended at `now` although the worker still
/// held and renewed it: see [`Worker::note_oversleep`].
fn overslept(running: &Running, now: Instant) -> bool {
    !running.lost && !running.capped && running.lease_until <= now
}

struct Running {
    fence: Fence,
    outputs: Vec<SlotContract>,
    /// The requested slices of each partitioned output.
    output_slices: Vec<OutputSlices>,
    checkpoint_contract: Option<String>,
    stop: Stop,
    /// On the worker's lease clock, like `lease_until`.
    renew_at: Instant,
    /// The lease is live at least until this instant on the lease clock.
    lease_until: Instant,
    lost: bool,
    /// The invocation's absolute deadline, Unix milliseconds.
    deadline_at_ms: Option<i64>,
    /// The store lease ends exactly at the absolute deadline. A renewal
    /// cannot extend it and is not attempted; the body is stopped at the
    /// deadline and its `deadline` failure is reported by this worker.
    capped: bool,
    /// The applied generation settings of the claim: what a report keeps.
    generation: GenerationSettings,
    /// The named limits the dispatch holds.
    limits: Vec<Held>,
    /// The task captures from a source: its success carries a capture.
    captures: bool,
}

/// What the envelope of `outcome` reports of the units its body spent
/// itself in the exclusive limits of `held`: what the body's reply said,
/// or, for a body that was stopped or ended without a reply, every such
/// limit with its last unit taken as spent now.
fn paced(held: &[Held], outcome: &Outcome) -> Vec<Paced> {
    let exclusive = |limit: &str| {
        held.iter()
            .any(|held| held.limit == limit && held.pace.is_some())
    };
    let report = match outcome {
        Outcome::Stopped(StopReason::Timeout | StopReason::Deadline) => None,
        Outcome::Failed {
            class,
            body_started,
            ..
        } if class == class::CHILD_PROTOCOL && *body_started != BodyStarted::No => None,
        Outcome::Succeeded { report, .. }
        | Outcome::Failed { report, .. }
        | Outcome::Throttled { report, .. }
        | Outcome::Deferred { report, .. }
        | Outcome::Evaluated { report, .. } => Some(report),
        Outcome::Stopped(_) | Outcome::LeaseEndedBeforeStart => return Vec::new(),
    };
    let mut paced: Vec<Paced> = match report {
        Some(report) => report
            .limits
            .iter()
            .filter(|spent| exclusive(&spent.limit))
            .map(|spent| Paced {
                limit: spent.limit.clone(),
                age_ms: u64::try_from(spent.age_ms)
                    .unwrap_or(0)
                    .min(flow_engine::retry::MAX_DELAY_MS),
            })
            .collect(),
        None => held
            .iter()
            .filter(|held| held.pace.is_some_and(|pace| pace.interval_ms > 0))
            .map(|held| Paced {
                limit: held.limit.clone(),
                age_ms: 0,
            })
            .collect(),
    };
    paced.sort();
    paced.dedup_by(|a, b| a.limit == b.limit);
    paced.truncate(flow_engine::envelope::PACED_LIMITS);
    paced
}

enum Completed {
    Accepted,
    Lost,
    Unknown,
}

struct Worker<'a, S: Store> {
    engine: &'a mut Engine<S>,
    programs: &'a dyn Programs,
    options: &'a ExecOptions,
    follow: Option<&'a str>,
    selector: Selector,
    renew_every: Duration,
    jobs: Option<mpsc::Sender<Job>>,
    done: mpsc::Receiver<Done>,
    running: HashMap<String, Running>,
    /// Envelopes whose commit is not decided yet.
    pending: Vec<Envelope>,
    /// Deferrals whose commit is not decided yet. The command replays its
    /// acknowledgement by identity, so each is simply sent again.
    pending_deferrals: Vec<Deferral>,
    programs_by_revision: HashMap<String, Result<Arc<dyn Program>, String>>,
    /// Each loaded plan's partitioned assets, or `None` for a plan that
    /// names no partition domain (its runs pin none).
    bindings_by_revision: HashMap<String, Option<Arc<Bindings>>>,
    /// Each run's resolved selection. Its pins never change, so one read
    /// serves every attempt of the run.
    selections: HashMap<String, Option<Arc<RunSelection>>>,
    values: HashMap<String, Arc<Vec<OutputRow>>>,
    reconcile_after: Option<InvocationId>,
    /// Claim nothing new; return once nothing runs.
    draining: bool,
    /// A lease of this worker ended before the worker renewed it: the
    /// process was stopped or starved past its lease, and another one may
    /// already act on what it held. It then writes no liveness again (no
    /// heartbeat, no exit record) and its registration expires by the
    /// heartbeat window ([`Self::note_oversleep`]).
    overslept: bool,
    /// The worker's roles hold `tasks`: it claims workflow tasks.
    claims_tasks: bool,
    /// The worker's roles hold `automation` and it follows no run: it
    /// evaluates due automations and dispatches their requests.
    evaluates: bool,
    /// When the next automation pass is due; `None`: at once.
    automation_at: Option<Instant>,
    /// The capability document's bounds, measured from `started`.
    bounds: flow_engine::eligibility::Bounds,
    started: Instant,
    report: WorkerReport,
    /// Shared with the stall guard when the caller set `on_stall`.
    watch: Option<Arc<Mutex<Watch>>>,
    /// When this worker last probed `catalog.export` for a change.
    catalog_probed: Option<Instant>,
    /// When this worker last probed `lineage.emit` for new events.
    lineage_probed: Option<Instant>,
    /// When this worker last probed `lineage.import` for new records.
    import_probed: Option<Instant>,
    /// When this worker last probed `history.export` for new history.
    history_probed: Option<Instant>,
    /// When a task body of this worker last finished.
    task_done: Option<Instant>,
    /// Kinds whose step, taken while about to exit, left no work.
    exit_taken: Vec<MaintenanceKind>,
    /// A claim or control step since this was cleared met a busy store or
    /// an unknown commit: its "nothing" proves nothing about what is
    /// stored.
    unsure: bool,
    /// Since the worker last made progress, it has already run the
    /// automation pass an idle exit asks for when an automation is due.
    exit_automated: bool,
    /// A task attempt of this worker finished (its completion was
    /// accepted) since the look before an idle exit last woke the
    /// triggers.
    finished_since_wake: bool,
    /// The open commit group.
    group: Group,
    /// Completions and claims may join a group now: the part of a loop pass
    /// from its finished bodies to its last claim.
    grouping: bool,
    /// The store groups commands; `false` once it answered that it does not.
    groups: bool,
    /// A body that finished while the loop waited, settled at the start of
    /// the next pass with the others.
    arrived: Option<Done>,
}

/// What the look at the store before an idle exit found.
enum IdleCheck {
    /// Nothing this worker may do is claimable now.
    Confirmed,
    /// It claimed or moved something, or asked for an automation pass.
    Moved,
    /// A step met a busy store or an unknown commit: look again later.
    Unsure,
}

/// What the stall guard sees of the coordinator: when it last began a step
/// and the earliest lease it held then.
struct Watch {
    beat: Instant,
    held_until: Option<Instant>,
}

/// How often the stall guard looks.
const GUARD_TICK: Duration = Duration::from_millis(250);

/// A look of the guard later than this after the one before means the
/// process itself was not running in between (stopped by a signal, or not
/// scheduled), so its coordinator was not either.
const GUARD_GAP: Duration = Duration::from_millis(4 * GUARD_TICK.as_millis() as u64);

/// The time the stall guard counts a stuck step over.
struct Looks {
    /// When the guard last looked.
    looked: Instant,
    /// When the guard last found that the process had not been running;
    /// `None`: not since it started.
    resumed: Option<Instant>,
}

impl Looks {
    fn new(now: Instant) -> Self {
        Self {
            looked: now,
            resumed: None,
        }
    }

    /// Whether, looking at `now`, the coordinator has been inside one step
    /// for `lease` while it held a lease that ended [`STALL_GRACE`] ago. A
    /// step is counted only from when this process last ran again: a whole
    /// process that was stopped (`SIGSTOP`) or starved did not stall inside
    /// a step, and its coordinator is given a lease to begin the next one
    /// before it is reported.
    fn stalled(&mut self, watch: &Watch, now: Instant, lease: Duration) -> bool {
        if now.saturating_duration_since(self.looked) > GUARD_GAP {
            self.resumed = Some(now);
        }
        self.looked = now;
        let since = self
            .resumed
            .map_or(watch.beat, |resumed| resumed.max(watch.beat));
        now.saturating_duration_since(since) >= lease
            && watch
                .held_until
                .is_some_and(|until| now >= until + STALL_GRACE)
    }
}

/// Report a coordinator that stays inside one step (a store call that does
/// not return) after a lease it held ended. Ends when `quit` is dropped.
fn guard(watch: Arc<Mutex<Watch>>, lease: Duration, hook: StallHook, quit: mpsc::Receiver<()>) {
    let mut looks = Looks::new(Instant::now());
    loop {
        match quit.recv_timeout(GUARD_TICK) {
            Err(mpsc::RecvTimeoutError::Timeout) => {}
            _ => return,
        }
        let now = Instant::now();
        let stalled = {
            let watch = watch.lock().unwrap_or_else(|poison| poison.into_inner());
            looks.stalled(&watch, now, lease)
        };
        if stalled {
            (hook.0)();
            return;
        }
    }
}

/// The maintenance ordering hook: announce `claim`, then wait for `hold`.
/// Answers false when the worker is stopped first (its parent may be gone):
/// the claim is then left to run out its lease.
fn held(
    hold: &Path,
    claim: &MaintenanceClaim,
    stop: Option<&AtomicBool>,
) -> Result<bool, ExecError> {
    let mut announce = hold.as_os_str().to_owned();
    announce.push(".claimed");
    let document = serde_json::json!({
        "kind": claim.fence.kind.as_str(),
        "scope": claim.fence.scope,
        "epoch": claim.fence.epoch,
        "worker": claim.fence.worker_incarnation,
        "lease_until_ms": claim.lease_until_ms,
    });
    std::fs::write(&announce, document.to_string())
        .map_err(|_| ExecError::Options("the maintenance hold could not be announced"))?;
    while !hold.exists() {
        if stop.is_some_and(|stop| stop.load(Ordering::SeqCst)) {
            return Ok(false);
        }
        thread::sleep(Duration::from_millis(20));
    }
    Ok(true)
}

/// A store that is momentarily busy is not a failure of the command.
fn busy<T>(result: Result<T, Error>) -> Result<Option<T>, Error> {
    match result {
        Ok(value) => Ok(Some(value)),
        Err(Error::Store(StoreError::Transient(_))) => Ok(None),
        Err(error) => Err(error),
    }
}

/// A read that meets a busy store is repeated for a while before it fails.
fn patient<T>(mut read: impl FnMut() -> Result<T, Error>) -> Result<T, Error> {
    let mut tries = 0;
    loop {
        match read() {
            Err(Error::Store(StoreError::Transient(_))) if tries < 200 => {
                tries += 1;
                thread::sleep(Duration::from_millis(10));
            }
            other => return other,
        }
    }
}

/// Clear every open input-unavailability record whose bytes this worker's
/// stores hold again, verified against the output row's size and digest
/// (guard 8): putting the bytes back and resuming is how an operator
/// releases the consumers. Records of bytes still missing stay open.
pub(super) fn reverify_inputs<S: Store>(
    engine: &mut Engine<S>,
    stores: &Stores,
) -> Result<(), ExecError> {
    const PAGE: u32 = 64;
    let check = stores.check();
    let mut after: Option<(String, String)> = None;
    loop {
        let page = patient(|| engine.unavailable_inputs(after.as_ref(), PAGE))?;
        for record in &page {
            let heads = patient(|| engine.output_heads(&record.commit))?;
            let present = heads
                .iter()
                .find(|head| head.slot == record.slot)
                .and_then(flow_store_api::OutputHead::artifact)
                .is_some_and(|artifact| check(&artifact));
            if present {
                patient(|| engine.restore_input(&record.commit, &record.slot))?;
            }
        }
        match page.last() {
            Some(last) if page.len() == PAGE as usize => {
                after = Some((last.commit.clone(), last.slot.clone()));
            }
            _ => return Ok(()),
        }
    }
}

pub(super) fn run<S: Store>(
    engine: &mut Engine<S>,
    programs: &dyn Programs,
    follow: Option<&str>,
    options: &ExecOptions,
) -> Result<(Exit, Option<RunStatus>, WorkerReport), ExecError> {
    if options.slots == 0 || options.slots > 4096 {
        return Err(ExecError::Options("slots must be between 1 and 4096"));
    }
    if !(100..=MAX_LEASE_MS).contains(&options.lease_ms) {
        return Err(ExecError::Options(
            "lease_ms must be between 100 and 3600000",
        ));
    }
    if !valid_key(&options.worker) || !valid_key(&options.host) {
        return Err(ExecError::Options("worker and host must be valid keys"));
    }
    if !options.queues.iter().all(|queue| valid_key(queue)) {
        return Err(ExecError::Options("queues must be valid keys"));
    }
    // The stores this worker can read are part of what it registers: guard
    // 8 dispatches an external input only to a worker that named its store.
    let capability = options
        .capability
        .as_deref()
        .unwrap_or(flow_engine::EMPTY_CAPABILITY);
    let Some(capability) = options.artifacts.capability(capability) else {
        return Err(ExecError::Options("capability must be a JSON object"));
    };
    let capability = capability.as_str();
    if capability.is_empty() || capability.len() > flow_engine::MAX_CAPABILITY_BYTES {
        return Err(ExecError::Options("capability must be a bounded document"));
    }
    // Roles and bounds are read from the document the worker registers, so
    // what it does is what the deployment records about it.
    let Ok(profile) = flow_engine::eligibility::WorkerProfile::parse(capability) else {
        return Err(ExecError::Options(
            "capability must be a valid worker profile (roles, bounds and lists)",
        ));
    };
    if let Some(maintenance) = &options.maintenance {
        let mut settings = maintenance.settings;
        // `max_items` also bounds the rows of one maintenance step.
        if let Some(items) = profile.bounds.max_items {
            settings.batch = settings.batch.min(u32::try_from(items).unwrap_or(u32::MAX));
        }
        if engine.set_maintenance(settings).is_err() {
            return Err(ExecError::Options("maintenance settings are out of range"));
        }
    }
    // A registration whose commit is unknown is simply repeated: an unused
    // worker row is harmless (`workers.reap` removes it) and incarnations
    // are never reused anyway.
    let incarnation = match &options.incarnation {
        Some(incarnation) if valid_key(incarnation) => incarnation.clone(),
        Some(_) => return Err(ExecError::Options("incarnation must be a valid key")),
        None => loop {
            match engine.register_worker_with(&options.worker, &options.host, capability) {
                Ok(incarnation) => break incarnation,
                Err(Error::CommitUnknown | Error::Store(StoreError::Transient(_))) => {
                    thread::sleep(MIN_IDLE);
                }
                Err(error) => return Err(error.into()),
            }
        },
    };
    let (jobs, queue) = mpsc::channel::<Job>();
    let (finished, done) = mpsc::channel();
    let queue = Arc::new(Mutex::new(queue));
    for slot in 0..options.slots {
        let (queue, finished) = (queue.clone(), finished.clone());
        let spawned = thread::Builder::new()
            .name(format!("flow-slot-{slot}"))
            .spawn(move || {
                loop {
                    let next = queue
                        .lock()
                        .unwrap_or_else(|poison| poison.into_inner())
                        .recv();
                    let Ok(job) = next else { return };
                    if finished.send(run_job(job)).is_err() {
                        return;
                    }
                }
            });
        if spawned.is_err() {
            return Err(ExecError::Options("slot threads could not be started"));
        }
    }
    let mut worker = Worker {
        engine,
        programs,
        options,
        follow,
        selector: Selector {
            queues: options.queues.clone(),
            only: None,
        },
        renew_every: Duration::from_millis(u64::from(options.lease_ms) / 3).min(MAX_RENEW_INTERVAL),
        jobs: Some(jobs),
        done,
        running: HashMap::new(),
        pending: Vec::new(),
        pending_deferrals: Vec::new(),
        programs_by_revision: HashMap::new(),
        bindings_by_revision: HashMap::new(),
        selections: HashMap::new(),
        values: HashMap::new(),
        reconcile_after: None,
        draining: false,
        overslept: false,
        claims_tasks: profile.roles.tasks(),
        evaluates: follow.is_none() && profile.roles.automation(),
        automation_at: None,
        bounds: profile.bounds,
        started: Instant::now(),
        report: WorkerReport {
            incarnation,
            ..WorkerReport::default()
        },
        watch: None,
        catalog_probed: None,
        lineage_probed: None,
        import_probed: None,
        history_probed: None,
        task_done: None,
        exit_taken: Vec::new(),
        unsure: false,
        exit_automated: false,
        finished_since_wake: false,
        group: Group::default(),
        grouping: false,
        groups: true,
        arrived: None,
    };
    let mut quit_guard = None;
    if let Some(hook) = options.on_stall.clone() {
        // The guard compares lease ends with the monotonic clock.
        if options.lease_clock.is_manual() {
            return Err(ExecError::Options(
                "a manual lease clock cannot drive the stall guard",
            ));
        }
        let watch = Arc::new(Mutex::new(Watch {
            beat: Instant::now(),
            held_until: None,
        }));
        let (quit, quitting) = mpsc::channel();
        let (shared, lease) = (watch.clone(), worker.lease());
        if thread::Builder::new()
            .name("flow-stall-guard".into())
            .spawn(move || guard(shared, lease, hook, quitting))
            .is_err()
        {
            return Err(ExecError::Options("the stall guard could not be started"));
        }
        worker.watch = Some(watch);
        quit_guard = Some(quit);
    }
    let result = worker.work();
    if result.is_err() {
        worker.close_group();
        worker.abandon();
    }
    // However the loop ended, this incarnation admits nothing again: record
    // it, so `tasks explain` stops counting it and its named slot is free.
    // Attempts it still holds keep their fences. Best effort: a store that
    // cannot take the write leaves the heartbeat to expire instead, and so
    // does a worker that overslept a lease (it writes no liveness).
    for _ in 0..EXIT_TRIES {
        if worker.overslept {
            break;
        }
        match worker.engine.exit_worker(&worker.report.incarnation) {
            Err(Error::CommitUnknown | Error::Store(StoreError::Transient(_))) => {
                thread::sleep(Duration::from_millis(50));
            }
            _ => break,
        }
    }
    drop(quit_guard);
    let (exit, status) = result?;
    Ok((exit, status, worker.report))
}

impl<S: Store> Worker<'_, S> {
    fn lease(&self) -> Duration {
        Duration::from_millis(u64::from(self.options.lease_ms))
    }

    /// A bound of the capability is reached: claim nothing new.
    fn bounded(&self) -> bool {
        let items = self.report.claimed + self.report.maintenance.len() as u64;
        self.bounds
            .max_wall_ms
            .is_some_and(|wall| self.started.elapsed() >= Duration::from_millis(wall))
            || self.bounds.max_items.is_some_and(|limit| items >= limit)
    }

    fn work(&mut self) -> Result<(Exit, Option<RunStatus>), ExecError> {
        let started = self.started;
        let mut last_control = started;
        let mut last_status: Option<Instant> = None;
        let mut status_cost = Duration::ZERO;
        let mut last_reconcile = started;
        let mut idle_since: Option<Instant> = None;
        let mut idle_wait = MIN_IDLE;
        let mut last_drain_check: Option<Instant> = None;
        let mut last_heartbeat = Instant::now();
        // The awaited run (`await_run`) has a task that waits for a stored
        // time: no idle exit before this, the local time of the earliest.
        let mut await_until: Option<Instant> = None;
        // The followed run is settled: claim nothing more, finish what runs.
        let mut settled: Option<RunStatus> = None;
        loop {
            self.beat();
            self.note_oversleep();
            if last_heartbeat.elapsed() >= HEARTBEAT {
                last_heartbeat = Instant::now();
                let span = trace::start();
                let beat = self.heartbeat();
                trace::end(span, "heartbeat", None);
                beat?;
            }
            if !self.draining {
                self.draining = self
                    .options
                    .drain
                    .as_ref()
                    .is_some_and(|drain| drain.load(Ordering::SeqCst));
                if !self.draining && last_drain_check.is_none_or(|at| at.elapsed() >= DRAIN_CHECK) {
                    last_drain_check = Some(Instant::now());
                    // A registration that is gone was drained and reaped; one
                    // recorded as exited (its named slot was taken over after
                    // its heartbeat expired) admits nothing either.
                    let row = busy(self.engine.worker(&self.report.incarnation))?;
                    self.draining = row.is_some_and(|row| {
                        row.is_none_or(|row| {
                            row.drain_requested_at_ms.is_some() || row.exited_at_ms.is_some()
                        })
                    });
                }
            }
            let mut progressed = false;
            // From here to the last claim of this pass, completions and
            // the claims they make possible share a commit group.
            self.grouping = true;
            let mut arrived = self.arrived.take();
            while let Some(done) = arrived.take().or_else(|| self.done.try_recv().ok()) {
                self.finished(done)?;
                // Many bodies can end at once: renew what is due between
                // their completions.
                self.renew_due()?;
                progressed = true;
            }
            progressed |= self.resolve_pending()?;
            self.renew_due()?;

            let interrupted = self
                .options
                .stop
                .as_ref()
                .is_some_and(|stop| stop.load(Ordering::SeqCst));
            let overdue = self
                .options
                .deadline
                .is_some_and(|limit| started.elapsed() >= limit);
            if interrupted || overdue {
                self.flush()?;
                self.abandon();
                let status = self.status()?;
                let exit = if interrupted {
                    Exit::Interrupted
                } else {
                    Exit::Deadline
                };
                return Ok((exit, status));
            }
            if settled.is_some() && self.quiet()? {
                return Ok((Exit::Settled, settled));
            }

            if self.draining && self.quiet()? {
                let status = self.status()?;
                return Ok((Exit::Drained, status));
            }
            let bounded = self.bounded();
            if bounded && self.quiet()? {
                let status = self.status()?;
                return Ok((Exit::Bounded, status));
            }
            let spent = self.draining
                || bounded
                || self
                    .options
                    .max_attempts
                    .is_some_and(|limit| self.report.claimed >= limit);
            if spent && self.quiet()? {
                let status = self.status()?;
                return Ok((Exit::AttemptLimit, status));
            }
            // A transaction of this worker ended a backfill's member run
            // and made the backfill due: evaluate it now, so the next
            // member is requested in this pass, not at the next probe.
            if self.engine.take_woken() {
                self.automation_at = None;
            }
            // The automation pass: after recovery and propagation, before
            // task claims, so a run it dispatches is claimed at once.
            if self.evaluates && !spent && self.automation_at.is_none_or(|at| Instant::now() >= at)
            {
                self.flush()?;
                progressed |= self.automate()?;
            }
            let mut claimed = false;
            while settled.is_none()
                && !spent
                && self.claims_tasks
                && !self.bounded()
                && self.running.len() + self.group.claimed.len() < self.options.slots
                && self
                    .options
                    .max_attempts
                    .is_none_or(|limit| self.report.claimed < limit)
            {
                if !self.claim()? {
                    break;
                }
                claimed = true;
            }
            // The group ends with this pass's claims: commit it and start
            // what it admitted.
            self.flush()?;
            self.grouping = false;
            progressed |= claimed;
            let starved = settled.is_none() && !spent && self.running.len() < self.options.slots;
            if (starved && !claimed) || last_control.elapsed() >= CONTROL_INTERVAL {
                last_control = Instant::now();
                if self.control()? {
                    // Something became claimable or settled: look again at once.
                    continue;
                }
            }

            if let (Some(run), None) = (self.follow, &settled) {
                // Looked at when nothing was claimable, and now and then
                // while this worker is busy with other runs. The read costs
                // time on a large run, so it is spaced by its own cost.
                let since = last_status.map(|at| at.elapsed());
                let due = match since {
                    None => true,
                    Some(since) if starved && !claimed => since >= status_cost * 10,
                    Some(since) => since >= STATUS_INTERVAL.max(status_cost * 10),
                };
                if due {
                    let before = Instant::now();
                    let span = trace::start();
                    let status = self.settled_status(run);
                    trace::end(span, "status", None);
                    let status = status?;
                    status_cost = before.elapsed();
                    last_status = Some(Instant::now());
                    if let Some(status) = status {
                        settled = Some(status);
                        continue;
                    }
                }
            } else if self.follow.is_none()
                && starved
                && !claimed
                && self.running.is_empty()
                && last_reconcile.elapsed() >= IDLE_RECONCILE
            {
                last_reconcile = Instant::now();
                self.reconcile(1)?;
                // A step that leaves work keeps the worker looking at once.
                progressed |= self.maintain(false)?.1;
            }

            if progressed {
                idle_since = None;
                idle_wait = MIN_IDLE;
                self.exit_automated = false;
                continue;
            }
            if await_until.is_some_and(|until| Instant::now() >= until) {
                // The awaited time has come: look for its work for a whole
                // idle period before the run's waits are read again.
                await_until = None;
                idle_since = None;
                idle_wait = MIN_IDLE;
                continue;
            }
            if self.running.is_empty() && !self.undecided() {
                let since = *idle_since.get_or_insert_with(Instant::now);
                if self.follow.is_none()
                    && await_until.is_none()
                    && self
                        .options
                        .idle_exit
                        .is_some_and(|limit| since.elapsed() >= limit)
                {
                    // About to exit: take each due job first, one step at a
                    // time; a kind whose step left no work is not taken again
                    // before the worker exits (or runs a task).
                    let (claimed, more) = self.maintain(true)?;
                    if let Some(kind) = claimed {
                        if !more {
                            self.exit_taken.push(kind);
                        }
                        continue;
                    }
                    // The exit is decided from the store, not from how long
                    // the worker has waited: nothing it may run is
                    // claimable now, read after the last control step.
                    match self.idle_check()? {
                        IdleCheck::Confirmed => {}
                        IdleCheck::Moved => {
                            idle_since = None;
                            idle_wait = MIN_IDLE;
                            continue;
                        }
                        IdleCheck::Unsure => {
                            self.wait_idle(&mut idle_wait, await_until)?;
                            continue;
                        }
                    }
                    if let Some(run) = self.options.await_run.clone()
                        && let Some(waits) = patient(|| self.engine.run_due(&run))?
                    {
                        if let Some(due) = waits.due_ms {
                            let ahead =
                                u64::try_from(due.saturating_sub(waits.now_ms)).unwrap_or(0);
                            await_until = Some(Instant::now() + Duration::from_millis(ahead));
                            self.report.awaits += 1;
                            continue;
                        }
                        self.report.awaited_paused = waits.paused;
                        self.report.awaited_held = waits.held;
                    }
                    if let Some(name) = self.options.await_backfill.clone()
                        && let Some(waits) = patient(|| self.engine.backfill_due(&name))?
                    {
                        // A time already reached is this worker's to act on
                        // only through an automation pass.
                        let due = waits
                            .due_ms
                            .filter(|due| self.evaluates || *due > waits.now_ms);
                        if let Some(due) = due {
                            let ahead =
                                u64::try_from(due.saturating_sub(waits.now_ms)).unwrap_or(0);
                            let mut until = Instant::now() + Duration::from_millis(ahead);
                            if due <= waits.now_ms {
                                if self.exit_automated {
                                    // The pass it asked for left the time
                                    // reached: wait for the next pass.
                                    until = self
                                        .automation_at
                                        .unwrap_or_else(|| Instant::now() + AUTOMATION_INTERVAL);
                                } else {
                                    self.exit_automated = true;
                                    self.automation_at = None;
                                }
                            }
                            await_until = Some(until);
                            self.report.awaits += 1;
                            continue;
                        }
                        self.report.awaited_paused = waits.paused;
                        self.report.awaited_held = waits.held;
                    }
                    return Ok((Exit::Idle, None));
                }
            } else {
                idle_since = None;
            }
            self.wait_idle(&mut idle_wait, await_until)?;
        }
    }

    /// Wait for a finished body, the next renewal, the awaited time or the
    /// poll bound, backing off while nothing happens.
    fn wait_idle(
        &mut self,
        idle_wait: &mut Duration,
        await_until: Option<Instant>,
    ) -> Result<(), ExecError> {
        let mut wait = (*idle_wait).min(self.options.poll.max(MIN_IDLE));
        if let Some(until) = await_until {
            wait = wait.min(until.saturating_duration_since(Instant::now()));
        }
        *idle_wait = (*idle_wait * 2).min(self.options.poll.max(MIN_IDLE));
        if let Some(next) = self
            .running
            .values()
            .filter(|running| !running.capped)
            .map(|running| running.renew_at)
            .min()
        {
            wait = wait.min(next.saturating_duration_since(self.options.lease_clock.now()));
        }
        if self.undecided() {
            wait = wait.min(Duration::from_millis(10));
        }
        if self.evaluates
            && let Some(at) = self.automation_at
        {
            wait = wait.min(at.saturating_duration_since(Instant::now()));
        }
        if let Ok(done) = self.done.recv_timeout(wait.max(MIN_IDLE)) {
            // Settled with any others, and the claims they make possible,
            // at the start of the next pass.
            self.arrived = Some(done);
            *idle_wait = MIN_IDLE;
        }
        Ok(())
    }

    /// Before an idle exit: whether the store shows nothing this worker
    /// may do now. A due automation gets one pass first (the pass is
    /// otherwise spaced by `automation_at`); then one control step and,
    /// after it, one claim, each of which must end with a definite
    /// answer. A claim that admits starts its body.
    fn idle_check(&mut self) -> Result<IdleCheck, ExecError> {
        // Tasks this worker finished may have made a trigger true: each
        // active trigger is made due, and the pass that follows evaluates
        // it before the exit is decided, whatever its `every`.
        if self.evaluates && self.finished_since_wake {
            match busy(self.engine.wake_triggers()) {
                Ok(None) | Err(Error::CommitUnknown) => return Ok(IdleCheck::Unsure),
                Ok(Some(woken)) => {
                    self.finished_since_wake = false;
                    if woken > 0 {
                        self.automation_at = None;
                        return Ok(IdleCheck::Moved);
                    }
                }
                Err(error) => return Err(error.into()),
            }
        }
        if self.evaluates && !self.exit_automated {
            match busy(self.engine.automation_work())? {
                None => return Ok(IdleCheck::Unsure),
                Some(work) if work.due() => {
                    self.exit_automated = true;
                    self.automation_at = None;
                    return Ok(IdleCheck::Moved);
                }
                Some(_) => {}
            }
        }
        self.unsure = false;
        if self.control()? {
            return Ok(IdleCheck::Moved);
        }
        let may_claim = self.claims_tasks
            && !self.bounded()
            && self.running.len() < self.options.slots
            && self
                .options
                .max_attempts
                .is_none_or(|limit| self.report.claimed < limit);
        if !self.unsure && may_claim && self.claim()? {
            return Ok(IdleCheck::Moved);
        }
        Ok(if self.unsure {
            IdleCheck::Unsure
        } else {
            IdleCheck::Confirmed
        })
    }

    /// One automation pass ([`Engine::automation_pass`]): evaluate due
    /// automations and dispatch pending requests, bounded by the applied
    /// `maintenance.max-items`. Returns whether it created or dispatched
    /// anything. With nothing due it only reads.
    fn automate(&mut self) -> Result<bool, ExecError> {
        let limit = self
            .engine
            .maintenance_settings()
            .batch
            .clamp(1, MAX_DISCOVERY_PAGE);
        let pass = match busy(self.engine.automation_pass(limit)) {
            Ok(Some(pass)) => pass,
            // Undecided: the next pass reads what is stored.
            Ok(None) | Err(Error::CommitUnknown) => {
                self.automation_at = Some(Instant::now() + MIN_IDLE.max(Duration::from_millis(10)));
                return Ok(false);
            }
            Err(error) => return Err(error.into()),
        };
        let interval = AUTOMATION_INTERVAL.max(self.options.poll);
        let until_due = pass.next_ms.map(|next| {
            Duration::from_millis(u64::try_from(next.saturating_sub(pass.now_ms)).unwrap_or(0))
        });
        self.automation_at =
            Some(Instant::now() + until_due.map_or(interval, |due| due.min(interval)));
        self.report.next_automation_ms = pass.next_ms;
        if pass.ran {
            self.report.automation_passes += 1;
        }
        self.report.automation_requested += u64::from(pass.evaluated.requested);
        self.report.automation_dispatched +=
            u64::from(pass.dispatched.dispatched + pass.dispatched.replayed);
        self.report.automation_skipped += u64::from(pass.dispatched.skipped);
        Ok(pass.evaluated.requested > 0
            || pass.dispatched.dispatched + pass.dispatched.replayed > 0)
    }

    /// Claim one due maintenance job and complete its step. Returns the
    /// kind claimed and whether it is due again at once, its step having
    /// left work. `exiting`: the worker is about to exit idle, and offers
    /// no kind in `exit_taken`.
    fn maintain(&mut self, exiting: bool) -> Result<(Option<MaintenanceKind>, bool), ExecError> {
        let Some(maintenance) = &self.options.maintenance else {
            return Ok((None, false));
        };
        if self.draining || maintenance.kinds.is_empty() || self.bounded() {
            return Ok((None, false));
        }
        let mut kinds = maintenance.kinds.clone();
        if exiting {
            kinds.retain(|kind| !self.exit_taken.contains(kind));
        }
        if kinds.contains(&MaintenanceKind::CatalogExport) && !self.catalog_pending(exiting)? {
            kinds.retain(|kind| *kind != MaintenanceKind::CatalogExport);
        }
        if kinds.contains(&MaintenanceKind::LineageEmit) && !self.lineage_pending(exiting)? {
            kinds.retain(|kind| *kind != MaintenanceKind::LineageEmit);
        }
        if kinds.contains(&MaintenanceKind::HistoryExport) && !self.history_pending(exiting)? {
            kinds.retain(|kind| *kind != MaintenanceKind::HistoryExport);
        }
        if kinds.contains(&MaintenanceKind::LineageImport) && !self.import_pending(exiting)? {
            kinds.retain(|kind| *kind != MaintenanceKind::LineageImport);
        }
        // The sweep lists and deletes in this worker's publication store.
        if self.options.artifacts.publication().is_none() {
            kinds.retain(|kind| *kind != MaintenanceKind::ArtifactsSweep);
        }
        if kinds.is_empty() {
            return Ok((None, false));
        }
        self.report.maintenance_checks += 1;
        let claimed =
            self.engine
                .claim_maintenance(&self.report.incarnation, &kinds, self.options.lease_ms);
        let claim = match claimed {
            Ok(Some(claim)) => claim,
            Ok(None) => return Ok((None, false)),
            // A claim that did take effect runs out its lease.
            Err(Error::CommitUnknown | Error::Store(StoreError::Transient(_))) => {
                return Ok((None, false));
            }
            Err(error) => return Err(error.into()),
        };
        let ordinal = self.report.maintenance.len() + 1;
        if let Some(hold) = &maintenance.hold
            && ordinal >= maintenance.hold_from as usize
            && !held(hold, &claim, self.options.stop.as_deref())?
        {
            return Ok((None, false));
        }
        let completed = if claim.fence.kind.external() {
            let outcome = if claim.fence.kind == MaintenanceKind::ArtifactsSweep {
                self.sweep(&claim)?
            } else {
                self.external(&claim)?
            };
            self.engine
                .complete_external_maintenance(&claim.fence, outcome)
        } else {
            self.engine.complete_maintenance(&claim.fence)
        };
        let (more, outcome) = match completed {
            Ok(step) => (
                step.more,
                MaintenanceOutcome {
                    kind: step.kind,
                    epoch: step.epoch,
                    items: step.items,
                    refused: false,
                },
            ),
            Err(Error::Rejected(Rejection::Stale)) => (
                false,
                MaintenanceOutcome {
                    kind: claim.fence.kind,
                    epoch: claim.fence.epoch,
                    items: Vec::new(),
                    refused: true,
                },
            ),
            // Undecided: the lease runs out and the step is taken again.
            Err(Error::CommitUnknown | Error::Store(StoreError::Transient(_))) => {
                return Ok((Some(claim.fence.kind), false));
            }
            Err(error) => return Err(error.into()),
        };
        self.report.maintenance.push(outcome);
        Ok((Some(claim.fence.kind), more))
    }

    /// Whether to offer `catalog.export` to the claim: a publisher is
    /// configured, the job is due with a destination applied, and the
    /// publisher's read-only probe finds a change. A resident worker probes
    /// at most once per `catalog_interval_ms`; one about to exit probes
    /// again if it ran a task since its last probe.
    fn catalog_pending(&mut self, exiting: bool) -> Result<bool, ExecError> {
        let Some(hook) = self
            .options
            .maintenance
            .as_ref()
            .and_then(|maintenance| maintenance.catalog.clone())
        else {
            return Ok(false);
        };
        let interval = Duration::from_millis(
            u64::try_from(self.engine.maintenance_settings().catalog_interval_ms).unwrap_or(0),
        );
        let fresh = self.catalog_probed.is_some_and(|probed| {
            probed.elapsed() < interval
                && !(exiting && self.task_done.is_some_and(|done| done >= probed))
        });
        if fresh {
            return Ok(false);
        }
        let Some(status) = busy(self.engine.maintenance())? else {
            return Ok(false);
        };
        let due = status
            .jobs
            .iter()
            .any(|job| job.kind == MaintenanceKind::CatalogExport && status.claimable(job));
        let Some(export) = status.catalog.filter(|_| due) else {
            return Ok(false);
        };
        self.catalog_probed = Some(Instant::now());
        Ok(hook.0.pending(&export))
    }

    /// Whether to offer `lineage.emit` to the claim, as
    /// [`Self::catalog_pending`] decides for `catalog.export`: an emitter is
    /// configured, the job is due with a destination applied, and the
    /// emitter's read-only probe finds something to emit.
    fn lineage_pending(&mut self, exiting: bool) -> Result<bool, ExecError> {
        let Some(hook) = self
            .options
            .maintenance
            .as_ref()
            .and_then(|maintenance| maintenance.lineage.clone())
        else {
            return Ok(false);
        };
        let interval = Duration::from_millis(
            u64::try_from(self.engine.maintenance_settings().lineage_interval_ms).unwrap_or(0),
        );
        let fresh = self.lineage_probed.is_some_and(|probed| {
            probed.elapsed() < interval
                && !(exiting && self.task_done.is_some_and(|done| done >= probed))
        });
        if fresh {
            return Ok(false);
        }
        let Some(status) = busy(self.engine.maintenance())? else {
            return Ok(false);
        };
        let due = status
            .jobs
            .iter()
            .any(|job| job.kind == MaintenanceKind::LineageEmit && status.claimable(job));
        let Some(emit) = status.lineage.filter(|_| due) else {
            return Ok(false);
        };
        self.lineage_probed = Some(Instant::now());
        Ok(hook.0.pending(&emit))
    }

    /// Whether to offer `lineage.import` to the claim, as
    /// [`Self::lineage_pending`] decides for `lineage.emit`: an importer is
    /// configured, the job is due with an import applied, and the
    /// importer's probe finds something to record.
    fn import_pending(&mut self, exiting: bool) -> Result<bool, ExecError> {
        let Some(hook) = self
            .options
            .maintenance
            .as_ref()
            .and_then(|maintenance| maintenance.imports.clone())
        else {
            return Ok(false);
        };
        let interval = Duration::from_millis(
            u64::try_from(self.engine.maintenance_settings().lineage_interval_ms).unwrap_or(0),
        );
        let fresh = self.import_probed.is_some_and(|probed| {
            probed.elapsed() < interval
                && !(exiting && self.task_done.is_some_and(|done| done >= probed))
        });
        if fresh {
            return Ok(false);
        }
        let Some(status) = busy(self.engine.maintenance())? else {
            return Ok(false);
        };
        let due = status
            .jobs
            .iter()
            .any(|job| job.kind == MaintenanceKind::LineageImport && status.claimable(job));
        let Some(imports) = status.imports.filter(|_| due) else {
            return Ok(false);
        };
        self.import_probed = Some(Instant::now());
        Ok(hook.0.pending(&imports))
    }

    /// Whether to offer `history.export` to the claim, as
    /// [`Self::lineage_pending`] decides for `lineage.emit`.
    fn history_pending(&mut self, exiting: bool) -> Result<bool, ExecError> {
        let Some(hook) = self
            .options
            .maintenance
            .as_ref()
            .and_then(|maintenance| maintenance.history.clone())
        else {
            return Ok(false);
        };
        let interval = Duration::from_millis(
            u64::try_from(self.engine.maintenance_settings().history_interval_ms).unwrap_or(0),
        );
        let fresh = self.history_probed.is_some_and(|probed| {
            probed.elapsed() < interval
                && !(exiting && self.task_done.is_some_and(|done| done >= probed))
        });
        if fresh {
            return Ok(false);
        }
        let Some(status) = busy(self.engine.maintenance())? else {
            return Ok(false);
        };
        let due = status
            .jobs
            .iter()
            .any(|job| job.kind == MaintenanceKind::HistoryExport && status.claimable(job));
        let Some(export) = status.history.filter(|_| due) else {
            return Ok(false);
        };
        self.history_probed = Some(Instant::now());
        Ok(hook.0.pending(&export))
    }

    /// One page of an `artifacts.sweep` pass over the publication store:
    /// list from the job's cursor, let the engine decide, delete what it
    /// decided and record the deletes. The deleted digests, or a stable
    /// error code.
    fn sweep(
        &mut self,
        claim: &MaintenanceClaim,
    ) -> Result<std::result::Result<Vec<String>, String>, ExecError> {
        let Some(store) = self.options.artifacts.publication() else {
            return Ok(Err("MAINTENANCE_STEP_UNAVAILABLE".to_owned()));
        };
        let limit = self
            .engine
            .maintenance_settings()
            .batch
            .min(flow_artifacts::MAX_LIST);
        let listed = match store.list(claim.cursor.as_deref(), limit) {
            Ok(listed) => listed,
            Err(_) => return Ok(Err("ARTIFACT_STORE_LIST_FAILED".to_owned())),
        };
        let next = (listed.len() >= limit as usize)
            .then(|| listed.last().map(|object| object.digest.clone()))
            .flatten();
        let objects: Vec<flow_engine::values::ListedObject> = listed
            .into_iter()
            .map(|object| flow_engine::values::ListedObject {
                digest: object.digest,
                size: i64::try_from(object.size).unwrap_or(i64::MAX),
                modified_at_ms: object.modified_at_ms,
            })
            .collect();
        let identity = store.identity().to_owned();
        let page = match self
            .engine
            .sweep_page(&claim.fence, &identity, &objects, next.as_deref())
        {
            Ok(page) => page,
            Err(Error::CommitUnknown | Error::Store(StoreError::Transient(_))) => {
                return Ok(Err("MAINTENANCE_STEP_UNDECIDED".to_owned()));
            }
            Err(Error::Rejected(Rejection::Stale)) => return Ok(Ok(Vec::new())),
            Err(error) => return Err(error.into()),
        };
        let mut deleted = Vec::new();
        for digest in page.delete {
            if store.delete(&digest).is_ok() {
                deleted.push(digest);
            }
        }
        if !deleted.is_empty() {
            match self.engine.sweep_deleted(&claim.fence, &identity, &deleted) {
                Ok(()) => {}
                // A later pass deletes them again and records it.
                Err(
                    Error::CommitUnknown
                    | Error::Store(StoreError::Transient(_))
                    | Error::Rejected(Rejection::Stale),
                ) => return Ok(Ok(Vec::new())),
                Err(error) => return Err(error.into()),
            }
        }
        Ok(Ok(deleted))
    }

    /// The sweep is removing objects a completion names: confirm each
    /// condemned object is still in its store and record it stored again.
    /// A `deleted` row whose object this worker placed again counts as
    /// stored. `false` while an object is being deleted or is not in its
    /// store: this worker keeps no bytes once placed, so the outcome cannot
    /// be completed.
    fn store_again(&mut self, rows: &[CondemnedRow]) -> Result<bool, ExecError> {
        for row in rows {
            if row.state == CondemnedState::Deleting {
                return Ok(false);
            }
            let artifact = flow_store_api::ArtifactRef {
                store: row.store.clone(),
                digest: row.digest.clone(),
                size: row.size,
            };
            let present = self
                .options
                .artifacts
                .by_identity(&row.store)
                .is_some_and(|store| store.probe(&artifact).is_ok());
            if !present {
                return Ok(false);
            }
            match self.engine.stored_again(row) {
                Ok(true) => {}
                Ok(false) => return Ok(false),
                Err(Error::CommitUnknown | Error::Store(StoreError::Transient(_))) => {
                    return Ok(false);
                }
                Err(error) => return Err(error.into()),
            }
        }
        Ok(true)
    }

    /// Perform the external step of `claim` on a helper thread, renewing the
    /// claim's lease meanwhile: the step's outcome, or a stable error code.
    /// A lease that could not be kept ends the wait; the step's late report
    /// is then refused as stale.
    fn external(
        &mut self,
        claim: &MaintenanceClaim,
    ) -> Result<std::result::Result<Vec<String>, String>, ExecError> {
        type Step = Box<dyn FnOnce() -> std::result::Result<Vec<String>, String> + Send>;
        let maintenance = self.options.maintenance.as_ref();
        let step: Option<(&str, Step)> = match claim.fence.kind {
            MaintenanceKind::CatalogExport => maintenance
                .and_then(|m| m.catalog.clone())
                .zip(claim.catalog.clone())
                .map(|(hook, export)| {
                    let step: Step = Box::new(move || hook.0.publish(&export));
                    ("flow-catalog-export", step)
                }),
            MaintenanceKind::LineageEmit => maintenance
                .and_then(|m| m.lineage.clone())
                .zip(claim.lineage.clone())
                .map(|(hook, emit)| {
                    let step: Step = Box::new(move || hook.0.emit(&emit));
                    ("flow-lineage-emit", step)
                }),
            MaintenanceKind::HistoryExport => maintenance
                .and_then(|m| m.history.clone())
                .zip(claim.history.clone())
                .map(|(hook, export)| {
                    let step: Step = Box::new(move || hook.0.export(&export));
                    ("flow-history-export", step)
                }),
            MaintenanceKind::LineageImport => maintenance
                .and_then(|m| m.imports.clone())
                .zip(claim.imports.clone())
                .map(|(hook, imports)| {
                    let step: Step = Box::new(move || hook.0.import(&imports));
                    ("flow-lineage-import", step)
                }),
            _ => None,
        };
        let Some((name, step)) = step else {
            return Ok(Err("MAINTENANCE_STEP_UNAVAILABLE".to_owned()));
        };
        let (sender, outcome) = mpsc::channel();
        let spawned = thread::Builder::new().name(name.into()).spawn(move || {
            let _ = sender.send(step());
        });
        if spawned.is_err() {
            return Ok(Err("MAINTENANCE_STEP_UNAVAILABLE".to_owned()));
        }
        let renew = Duration::from_millis(u64::from(self.options.lease_ms) / 3)
            .max(MIN_IDLE)
            .min(HEARTBEAT);
        loop {
            self.beat();
            self.heartbeat()?;
            match outcome.recv_timeout(renew) {
                Ok(result) => return Ok(result),
                Err(mpsc::RecvTimeoutError::Disconnected) => {
                    return Ok(Err("MAINTENANCE_STEP_FAILED".to_owned()));
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {}
            }
            match self
                .engine
                .renew_maintenance(&claim.fence, self.options.lease_ms)
            {
                Ok(_) | Err(Error::CommitUnknown | Error::Store(StoreError::Transient(_))) => {}
                // The lease passed on: wait for the step, whose report is stale.
                Err(Error::Rejected(Rejection::Stale)) => {
                    return Ok(outcome
                        .recv()
                        .unwrap_or_else(|_| Err("MAINTENANCE_STEP_FAILED".to_owned())));
                }
                Err(error) => return Err(error.into()),
            }
        }
    }

    /// Raise this registration's `last_seen_at_ms`, so the deployment sees
    /// the worker live ([`flow_engine::worker_live`]). A busy or unknown
    /// outcome is simply repeated at the next beat.
    fn heartbeat(&mut self) -> Result<(), ExecError> {
        if self.overslept {
            return Ok(());
        }
        match self.engine.heartbeat_worker(&self.report.incarnation) {
            Ok(_) | Err(Error::CommitUnknown | Error::Store(StoreError::Transient(_))) => Ok(()),
            Err(error) => Err(error.into()),
        }
    }

    /// Whether a lease this worker still holds, renews itself and has not
    /// given up ended on the lease clock: the process overslept it (it was
    /// stopped or starved), so it stops writing liveness for good. A lease
    /// capped at the task deadline ends there by design, and one already
    /// lost (refused or given up on a store fault) proves no oversleep.
    fn note_oversleep(&mut self) {
        let now = self.options.lease_clock.now();
        if self.running.values().any(|running| overslept(running, now)) {
            self.overslept = true;
        }
    }

    /// Tell the stall guard that a step begins, and which lease it holds.
    fn beat(&self) {
        if let Some(watch) = &self.watch {
            let held_until = self
                .running
                .values()
                .map(|running| running.lease_until)
                .min();
            let mut watch = watch.lock().unwrap_or_else(|poison| poison.into_inner());
            *watch = Watch {
                beat: Instant::now(),
                held_until,
            };
        }
    }

    /// Whether a command of this worker is still without a known result.
    fn undecided(&self) -> bool {
        !self.pending.is_empty() || !self.pending_deferrals.is_empty()
    }

    fn status(&mut self) -> Result<Option<RunStatus>, ExecError> {
        match self.follow {
            Some(run) => super::run_status(self.engine, run),
            None => Ok(None),
        }
    }

    /// The followed run's status when no worker can move it further.
    fn settled_status(&mut self, run: &str) -> Result<Option<RunStatus>, ExecError> {
        let Some(mut status) = super::run_status(self.engine, run)? else {
            return Err(ExecError::RunNotFound(run.to_owned()));
        };
        if !status.sealed {
            return Ok(None);
        }
        if status.counts.active() > 0 {
            // Ready work behind input bytes recorded unavailable (guard 8),
            // a retained once-only admission or a held write scope of
            // another invocation waits for an operator (who puts the bytes
            // back or resolves the hold); no worker moves it, so the run is
            // blocked rather than followed forever.
            if !self.running.is_empty() || !self.operator_blocks(run, &status.counts)? {
                return Ok(None);
            }
            status.state = RunState::Blocked;
            return Ok(Some(status));
        }
        if status.counts.unsettled() == 0 {
            return Ok(Some(status));
        }
        // Nothing is claimable, yet not everything is terminal. Before that
        // is reported as blocked, make sure no readiness update is merely
        // outstanding: drain propagation and sweep the waiting invocations.
        self.drain_propagation()?;
        self.reconcile_after = None;
        loop {
            self.reconcile(RECONCILE_PAGES)?;
            if self.reconcile_after.is_none() {
                break;
            }
        }
        self.drain_propagation()?;
        let Some(again) = super::run_status(self.engine, run)? else {
            return Err(ExecError::RunNotFound(run.to_owned()));
        };
        if again.counts != status.counts {
            return Ok(None);
        }
        if status.state == RunState::Active {
            // Waiting with nothing to wait for; never expected.
            status.state = RunState::Blocked;
        }
        Ok(Some(status))
    }

    /// Whether every active invocation of `run` is ready and waits for
    /// an operator: behind an open input-unavailability record, a retained
    /// once-only admission or another invocation's held write scope. Read
    /// only while nothing runs here; the first ready invocation that waits
    /// for anything else ends the reading.
    fn operator_blocks(&mut self, run: &str, counts: &super::Counts) -> Result<bool, ExecError> {
        use flow_engine::{Verdict, Wait};
        if counts.ready == 0 || counts.active() != counts.ready {
            return Ok(false);
        }
        let mut after: Option<String> = None;
        let mut blocked = 0;
        loop {
            let page = patient(|| {
                self.engine
                    .run_page(run, after.as_deref(), MAX_DISCOVERY_PAGE)
            })?;
            for (invocation, _) in &page.tasks {
                if invocation.state != flow_store_api::InvocationState::Ready {
                    continue;
                }
                let explained = patient(|| {
                    self.engine
                        .explain(&invocation.id, &self.report.incarnation)
                })?;
                match explained.as_ref().map(flow_engine::Explanation::verdict) {
                    Some(Verdict::Wait(
                        Wait::InputUnavailable { .. }
                        | Wait::OnceAdmitted { .. }
                        | Wait::ScopeReserved { held: true, .. },
                    )) => blocked += 1,
                    _ => return Ok(false),
                }
            }
            match page.tasks.last() {
                Some((last, _)) if page.tasks.len() == MAX_DISCOVERY_PAGE as usize => {
                    after = Some(last.id.task.clone());
                }
                _ => break,
            }
        }
        Ok(blocked == counts.ready)
    }

    /// Deliver every outstanding readiness update. A busy store or an
    /// unknown commit is simply asked again: the command is idempotent.
    fn drain_propagation(&mut self) -> Result<(), ExecError> {
        loop {
            match self.engine.propagate(CONTROL_PROPAGATION) {
                Ok(false) => return Ok(()),
                Ok(true) => {}
                Err(Error::CommitUnknown | Error::Store(StoreError::Transient(_))) => {
                    thread::sleep(Duration::from_millis(10));
                }
                Err(error) => return Err(error.into()),
            }
        }
    }

    /// Up to `pages` pages of the reconcile sweep, continuing at the cursor;
    /// the cursor is `None` again after a full sweep.
    fn reconcile(&mut self, pages: u32) -> Result<(), ExecError> {
        for _ in 0..pages {
            let after = self.reconcile_after.take();
            match self.engine.reconcile(after.as_ref()) {
                Ok(None) => break,
                Ok(next) => self.reconcile_after = next,
                // Idempotent: the same page is swept again.
                Err(Error::CommitUnknown | Error::Store(StoreError::Transient(_))) => {
                    self.reconcile_after = after;
                    thread::sleep(Duration::from_millis(10));
                    if self.reconcile_after.is_none() {
                        // Keep "unfinished" distinguishable from "done".
                        return self.reconcile(pages);
                    }
                }
                Err(error) => return Err(error.into()),
            }
        }
        Ok(())
    }

    /// One bounded control step. Returns whether it changed anything a claim
    /// or the status of a run could see.
    fn control(&mut self) -> Result<bool, ExecError> {
        let span = trace::start();
        let control = self.control_traced();
        trace::end(span, "control", None);
        control
    }

    fn control_traced(&mut self) -> Result<bool, ExecError> {
        let mut changed = false;
        let expired = busy(self.engine.expired(CONTROL_RECOVERIES))?;
        self.unsure |= expired.is_none();
        for id in expired.unwrap_or_default() {
            if self.reports_deadline(&id) {
                continue;
            }
            match busy(self.engine.recover_expired(&id)) {
                Ok(Some(Recovery::Ready)) => {
                    self.report.worked_on(&id.run);
                    self.report.recovered_ready += 1;
                    changed = true;
                }
                Ok(Some(Recovery::Held)) => {
                    self.report.worked_on(&id.run);
                    self.report.recovered_held += 1;
                    changed = true;
                }
                Ok(Some(_)) => {}
                Ok(None) | Err(Error::CommitUnknown) => self.unsure = true,
                Err(error) => return Err(error.into()),
            }
        }
        match busy(self.engine.propagate(CONTROL_PROPAGATION)) {
            Ok(Some(more)) => changed |= more,
            Ok(None) | Err(Error::CommitUnknown) => self.unsure = true,
            Err(error) => return Err(error.into()),
        }
        Ok(changed)
    }

    /// Whether this worker itself still reports the attempt of `id` whose
    /// lease the absolute deadline ended: its body runs here under a lease
    /// capped at the deadline and is stopped there, or its `deadline`
    /// failure awaits a decided commit. Its lease ending proves nothing lost,
    /// so its own control step leaves it to that report instead of holding
    /// it; once the body returned anything else, the attempt is no longer
    /// running here and the next step recovers it as usual.
    fn reports_deadline(&self, id: &InvocationId) -> bool {
        self.running
            .values()
            .any(|running| running.capped && !running.lost && &running.fence.invocation == id)
            || self.pending.iter().any(|envelope| {
                &envelope.fence.invocation == id
                    && matches!(&envelope.status, Status::Failed { class, .. } if class == class::DEADLINE)
            })
    }

    fn renew_due(&mut self) -> Result<(), ExecError> {
        let clock = &self.options.lease_clock;
        let now = clock.now();
        let (lease, every) = (self.lease(), self.renew_every);
        let due: Vec<String> = self
            .running
            .iter()
            .filter(|(_, running)| !running.lost && !running.capped && running.renew_at <= now)
            .map(|(attempt, _)| attempt.clone())
            .collect();
        // A renewal is never part of a group: what it returns is acted on.
        if !due.is_empty() {
            self.flush()?;
        }
        for attempt in due {
            let fence = self.running[&attempt].fence.clone();
            let before = clock.now();
            self.overslept |= overslept(&self.running[&attempt], before);
            let span = trace::start();
            let renewed = self.engine.renew(&fence, self.options.lease_ms);
            trace::end(span, "renew", Some(&attempt));
            let running = self.running.get_mut(&attempt).expect("still running");
            match renewed {
                Ok(until_ms) => {
                    self.report.renewals += 1;
                    running.capped = running.deadline_at_ms == Some(until_ms);
                    running.lease_until = before + lease;
                    running.renew_at = before + every;
                    running.stop.lease_until(running.lease_until);
                }
                Err(Error::Rejected(Rejection::Stale | Rejection::Inactive)) => {
                    running.lost = true;
                    running.stop.lease_lost();
                }
                Err(Error::CommitUnknown | Error::Store(StoreError::Transient(_))) => {
                    // Try again shortly; give up the body before the lease
                    // can have ended without us.
                    if before + every >= running.lease_until {
                        running.lost = true;
                        running.stop.lease_lost();
                    } else {
                        running.renew_at = before + Duration::from_millis(20);
                    }
                }
                Err(error) => return Err(error.into()),
            }
        }
        Ok(())
    }

    /// Claim one invocation and start its body, or, in a commit group,
    /// once the group commits. `false` when nothing is claimable.
    fn claim(&mut self) -> Result<bool, ExecError> {
        // Claims follow each other in one pass of the loop: renew what is
        // due before each.
        self.renew_due()?;
        let grouped = self.join()?;
        let lease_before = self.options.lease_clock.now();
        let span = trace::start();
        let claimed = self.engine.claim(
            &self.report.incarnation,
            &self.selector,
            self.options.lease_ms,
        );
        match &claimed {
            Ok(Some(admission)) => trace::end(span, "claim", Some(&admission.fence.attempt)),
            _ => trace::end(span, "claim_none", None),
        }
        // A scan that passed a task another transaction was deciding
        // (its flow's admission, a limit or a scope) proves nothing about it.
        self.unsure |= self.engine.take_contended();
        let admission = match claimed {
            Ok(Some(admission)) => admission,
            Ok(None) => return Ok(false),
            Err(Error::Store(StoreError::Transient(_))) => {
                self.unsure = true;
                return Ok(false);
            }
            Err(Error::CommitUnknown) => {
                self.report.unknown_claims += 1;
                self.unsure = true;
                return Ok(false);
            }
            // The worker is not registered under the active incarnation.
            Err(Error::Rejected(Rejection::Stale)) => return Err(ExecError::Inactive),
            Err(error) => return Err(error.into()),
        };
        self.report.claimed += 1;
        if grouped {
            self.group.claimed.push((admission, lease_before));
        } else {
            self.start(admission, lease_before)?;
        }
        Ok(true)
    }

    /// Start the body of a committed claim; `lease_before` is the lease
    /// clock before the claim.
    fn start(&mut self, admission: Admission, lease_before: Instant) -> Result<(), ExecError> {
        self.report.worked_on(&admission.fence.invocation.run);
        let stop = self.stop_for(&admission, lease_before)?;
        let (deadline_at_ms, capped) = (
            admission.deadline_at_ms,
            admission.deadline_at_ms == Some(admission.lease_until_ms),
        );
        // Held from the claim: its program, selection and input values are
        // read before the body starts (one read per producing commit, many
        // for a wide fan-in), and each read first renews what is due, this
        // attempt's lease included, so preparing it cannot outlast a lease.
        let attempt = admission.fence.attempt.clone();
        self.running.insert(
            attempt.clone(),
            Running {
                fence: admission.fence.clone(),
                outputs: admission.outputs.clone(),
                output_slices: admission.output_slices.clone(),
                checkpoint_contract: admission.checkpoint_contract.clone(),
                stop: stop.clone(),
                renew_at: lease_before + self.renew_every,
                lease_until: lease_before + self.lease(),
                lost: false,
                deadline_at_ms,
                capped,
                generation: admission.generation.clone(),
                limits: admission.limits.clone(),
                captures: admission.source.is_some(),
            },
        );
        stop.lease_until(lease_before + self.lease());
        let span = trace::start();
        let program = self.program(&admission.fence.invocation.revision)?;
        let selection = self.selection(
            &admission.fence.invocation.run,
            &admission.fence.invocation.revision,
        )?;
        let inputs = self.inputs(&admission)?;
        trace::end(span, "prepare", Some(&attempt));
        let Admission {
            fence,
            retries_used,
            outputs,
            checkpoint_contract,
            checkpoint,
            generation,
            context,
            flow,
            output_slices,
            limits: held,
            source,
            consumers,
            ..
        } = admission;
        let observe = generation.observed_schema;
        let refusal = match (&program, &inputs) {
            (Err(why), _) => Some((class::PROGRAM_UNAVAILABLE, why.as_str())),
            (_, Err(why)) => Some((class::INPUT_UNAVAILABLE, *why)),
            _ => None,
        };
        if let Some((class, why)) = refusal {
            // Established before any task code: recorded as a failure that
            // did not start, never left to expire.
            return self.finish(&attempt, Outcome::not_started(class, why), None);
        }
        let (Ok(program), Ok((inputs, fetch, asset_inputs, asset_fetch))) = (program, inputs)
        else {
            unreachable!("refusals returned above");
        };
        let job = Job {
            attempt: Attempt {
                fence,
                retries_used,
                inputs,
                outputs,
                resumable: checkpoint_contract.is_some(),
                checkpoint: None,
                context,
                flow,
                asset_inputs,
                output_slices,
                selection,
                limits: held,
                source,
                consumers,
            },
            program,
            stop,
            fetch,
            asset_fetch,
            checkpoint,
            checkpoint_contract,
            artifacts: self.options.artifacts.clone(),
            limits: self.engine.limits().clone(),
            observe,
        };
        // The lease counts from before the claim: a commit (of the claim or
        // of its group) or a preparation that took longer than the lease
        // has ended it already, and the body is not started.
        let now = self.options.lease_clock.now();
        if self
            .running
            .get(&attempt)
            .is_some_and(|running| !running.capped && (running.lost || running.lease_until <= now))
        {
            return self.release_unstarted(&attempt);
        }
        trace::end(trace::start(), "dispatch", Some(&attempt));
        if self
            .jobs
            .as_ref()
            .is_none_or(|jobs| jobs.send(job).is_err())
        {
            return Err(ExecError::Options("slot threads ended unexpectedly"));
        }
        Ok(())
    }

    /// Whether the next completion or claim joins a commit group, opening
    /// one if none is open; a full group is committed first.
    fn join(&mut self) -> Result<bool, ExecError> {
        if !self.grouping || !self.groups {
            return Ok(false);
        }
        if self.group.open && self.group.commands >= GROUP_COMMANDS {
            self.flush()?;
        }
        if !self.group.open {
            if !self.engine.group()? {
                self.groups = false;
                return Ok(false);
            }
            self.group.open = true;
        }
        self.group.commands += 1;
        Ok(true)
    }

    /// Commit the open group, then act on what it decided: count its
    /// completions and start its claims. After an unknown commit each
    /// completion is decided by identity, as after its own unknown commit,
    /// and each claim by renewing its fence ([`Self::confirm`]).
    fn flush(&mut self) -> Result<(), ExecError> {
        if !self.group.open {
            return Ok(());
        }
        let group = std::mem::take(&mut self.group);
        let span = trace::start();
        let committed = self.engine.commit_group();
        trace::end(span, "group", None);
        match committed {
            Ok(()) => {
                for (_, status) in &group.accepted {
                    self.count(*status);
                }
                // A claim refused before its body completes on its own.
                let grouping = std::mem::replace(&mut self.grouping, false);
                let started = group
                    .claimed
                    .into_iter()
                    .try_for_each(|(admission, before)| self.start(admission, before));
                self.grouping = grouping;
                started
            }
            Err(Error::CommitUnknown) => {
                // What the group's commands found proves nothing about
                // what is stored.
                self.unsure = true;
                self.pending
                    .extend(group.accepted.into_iter().map(|(envelope, _)| envelope));
                let grouping = std::mem::replace(&mut self.grouping, false);
                let confirmed = group
                    .claimed
                    .into_iter()
                    .try_for_each(|(admission, before)| self.confirm(admission, before));
                self.grouping = grouping;
                confirmed
            }
            Err(error) => Err(error.into()),
        }
    }

    /// A claim of a group whose commit is unknown. Renewing its fence tells
    /// whether it took effect: then it is started (its lease is counted
    /// from before the claim, as always); a stale fence means it never took
    /// effect and its task is claimable again. A renewal that cannot tell
    /// either leaves the claim, as an unknown claim of its own, to its lease
    /// and loss policy.
    fn confirm(&mut self, admission: Admission, lease_before: Instant) -> Result<(), ExecError> {
        self.report.unknown_claims += 1;
        let span = trace::start();
        let renewed = self.engine.renew(&admission.fence, self.options.lease_ms);
        trace::end(span, "renew", Some(&admission.fence.attempt));
        match renewed {
            Ok(_) => {
                self.report.renewals += 1;
                self.start(admission, lease_before)
            }
            Err(Error::Rejected(Rejection::Inactive)) => Err(ExecError::Inactive),
            Err(
                Error::Rejected(_) | Error::CommitUnknown | Error::Store(StoreError::Transient(_)),
            ) => {
                self.report.claimed -= 1;
                Ok(())
            }
            Err(error) => Err(error.into()),
        }
    }

    /// The loop ended with an error: keep what the open group decided and
    /// start none of its claims, which are left to their leases.
    fn close_group(&mut self) {
        if !self.group.open {
            return;
        }
        let group = std::mem::take(&mut self.group);
        self.report.abandoned += group.claimed.len() as u64;
        match self.engine.commit_group() {
            Ok(()) => {
                for (_, status) in &group.accepted {
                    self.count(*status);
                }
            }
            Err(_) => self
                .pending
                .extend(group.accepted.into_iter().map(|(envelope, _)| envelope)),
        }
    }

    /// Nothing runs and nothing awaits a decision, once the open group is
    /// committed: what it decided is what the worker then reports.
    fn quiet(&mut self) -> Result<bool, ExecError> {
        if !self.running.is_empty() || self.undecided() {
            return Ok(false);
        }
        self.flush()?;
        Ok(self.running.is_empty() && !self.undecided())
    }

    fn count(&mut self, status: OutcomeStatus) {
        self.finished_since_wake = true;
        match status {
            OutcomeStatus::Succeeded => self.report.succeeded += 1,
            OutcomeStatus::Failed => self.report.failed += 1,
        }
    }

    /// The clock bounds of an attempt on the worker's [`LeaseClock`];
    /// `claimed` is that clock before the claim.
    fn stop_for(&mut self, admission: &Admission, claimed: Instant) -> Result<Stop, ExecError> {
        let clock = self.options.lease_clock.clone();
        let deadline = match admission.deadline_at_ms {
            None => None,
            Some(deadline_at_ms) => {
                // The lease starts at the backend's claim time unless the
                // deadline capped it; only then is the clock read again.
                let lease = i64::from(self.options.lease_ms);
                let (now_ms, at) = if admission.lease_until_ms < deadline_at_ms {
                    (admission.lease_until_ms - lease, claimed)
                } else {
                    let at = clock.now();
                    (patient(|| self.engine.now_ms())?, at)
                };
                let left = u64::try_from(deadline_at_ms - now_ms).unwrap_or(0);
                Some(at + Duration::from_millis(left).saturating_sub(DEADLINE_MARGIN))
            }
        };
        let timeout = admission
            .attempt_timeout_ms
            .map(|ms| clock.now() + Duration::from_millis(u64::try_from(ms).unwrap_or(0)));
        Ok(Stop::new(deadline, timeout, clock))
    }

    fn program(&mut self, revision: &str) -> Result<Result<Arc<dyn Program>, String>, ExecError> {
        if let Some(known) = self.programs_by_revision.get(revision) {
            return Ok(known.clone());
        }
        let loaded = match patient(|| self.engine.plan_document(revision))? {
            None => Err("the plan document is not stored".to_owned()),
            Some(document) => match PlanSpec::parse(&document) {
                None => Err("the stored plan document does not parse".to_owned()),
                Some(plan) => {
                    let bindings = (!plan.partitions.domains.is_empty())
                        .then(|| Arc::new(plan.partitions.assets.clone()));
                    self.bindings_by_revision
                        .insert(revision.to_owned(), bindings);
                    self.programs.load(&plan)
                }
            },
        };
        self.programs_by_revision
            .insert(revision.to_owned(), loaded.clone());
        Ok(loaded)
    }

    /// The resolved selection of `run` (of plan `revision`, loaded by
    /// [`Self::program`]) every task of it reads: `None` for a plan without
    /// partition domains or a run that pins none. Pins are history, so a
    /// read after the claim sees what submission fixed.
    fn selection(
        &mut self,
        run: &str,
        revision: &str,
    ) -> Result<Option<Arc<RunSelection>>, ExecError> {
        let Some(Some(bindings)) = self.bindings_by_revision.get(revision).cloned() else {
            return Ok(None);
        };
        if let Some(selection) = self.selections.get(run) {
            return Ok(selection.clone());
        }
        let selection = patient(|| self.engine.run_selection(run, &bindings))?.map(Arc::new);
        if self.selections.len() >= VALUE_CACHE {
            self.selections.clear();
        }
        self.selections.insert(run.to_owned(), selection.clone());
        Ok(selection)
    }

    /// The rows of one accepted commit's outputs, cached.
    fn commit_rows(&mut self, commit: &str) -> Result<Arc<Vec<OutputRow>>, ExecError> {
        if let Some(rows) = self.values.get(commit) {
            return Ok(rows.clone());
        }
        // An attempt being prepared reads one commit after another: renew
        // what is due between them (see `claim`).
        self.renew_due()?;
        let rows = Arc::new(patient(|| self.engine.outputs(commit))?);
        if self.values.len() >= VALUE_CACHE {
            self.values.clear();
        }
        self.values.insert(commit.to_owned(), rows.clone());
        Ok(rows)
    }

    /// The pinned asset input slices with their inline values, and the
    /// rows of the external ones for the slot thread to read. `Err` names a
    /// bound slice whose output is gone.
    #[allow(clippy::type_complexity)]
    fn asset_inputs(
        &mut self,
        admission: &Admission,
    ) -> Result<Result<(Vec<AssetInputValue>, Vec<(usize, OutputRow)>), &'static str>, ExecError>
    {
        let mut out = Vec::with_capacity(admission.asset_inputs.len());
        let mut fetch = Vec::new();
        for input in &admission.asset_inputs {
            let mut value = AssetInputValue {
                parameter: input.parameter.clone(),
                asset: input.asset.clone(),
                key: input.key.clone(),
                window: input.window,
                state: input.state,
                codec: None,
                value: None,
            };
            if input.state == AssetInputState::Bound {
                let (Some(commit), Some(slot)) = (&input.commit, &input.slot) else {
                    return Ok(Err("a bound asset input names no output"));
                };
                let rows = self.commit_rows(commit)?;
                match rows.iter().find(|row| &row.slot == slot) {
                    Some(row) if row.representation == Representation::External => {
                        value.codec = Some(row.codec_contract.clone());
                        fetch.push((out.len(), row.clone()));
                    }
                    Some(row) => {
                        value.codec = Some(row.codec_contract.clone());
                        value.value = Some(row.bytes.clone());
                    }
                    None => return Ok(Err("a bound asset input has no accepted value")),
                }
            }
            out.push(value);
        }
        Ok(Ok((out, fetch)))
    }

    /// The pinned inputs with their inline values, and the rows of the
    /// external ones for the slot thread to read, then the same for the
    /// asset input slices. `Err` names a required input that has no
    /// accepted value.
    #[allow(clippy::type_complexity)]
    fn inputs(
        &mut self,
        admission: &Admission,
    ) -> Result<
        Result<
            (
                Vec<InputValue>,
                Vec<(usize, OutputRow)>,
                Vec<AssetInputValue>,
                Vec<(usize, OutputRow)>,
            ),
            &'static str,
        >,
        ExecError,
    > {
        let mut inputs = Vec::with_capacity(admission.inputs.len());
        let mut fetch = Vec::new();
        for input in &admission.inputs {
            let edge = &input.edge;
            let mut value = None;
            let mut codec = None;
            let mut external = false;
            if edge.kind == EdgeKind::Data {
                if let Some(evidence) = &input.evidence {
                    let rows = self.commit_rows(&evidence.commit)?;
                    match rows
                        .iter()
                        .find(|row| Some(&row.slot) == edge.slot.as_ref())
                    {
                        Some(row) if row.representation == Representation::External => {
                            external = true;
                            codec = Some(row.codec_contract.clone());
                            fetch.push((inputs.len(), row.clone()));
                        }
                        Some(row) => {
                            codec = Some(row.codec_contract.clone());
                            value = Some(row.bytes.clone());
                        }
                        None => {}
                    }
                }
                if value.is_none() && !external && !edge.optional {
                    return Ok(Err("a required input has no accepted value"));
                }
            }
            inputs.push(InputValue {
                predecessor: edge.predecessor.clone(),
                kind: edge.kind,
                parameter: edge.parameter.clone(),
                slot: edge.slot.clone(),
                optional: edge.optional,
                codec,
                state: input.state,
                value,
            });
        }
        Ok(match self.asset_inputs(admission)? {
            Ok((asset_inputs, asset_fetch)) => Ok((inputs, fetch, asset_inputs, asset_fetch)),
            Err(why) => Err(why),
        })
    }

    fn finished(&mut self, done: Done) -> Result<(), ExecError> {
        let span = trace::start();
        let attempt = done.attempt.clone();
        let finished = self.finished_traced(done);
        trace::end(span, "finish", Some(&attempt));
        finished
    }

    fn finished_traced(&mut self, done: Done) -> Result<(), ExecError> {
        self.task_done = Some(Instant::now());
        self.exit_taken.clear();
        if done.unavailable.is_empty() {
            return self.finish(&done.attempt, done.outcome, done.placed);
        }
        let Some(running) = self.running.remove(&done.attempt) else {
            return Ok(());
        };
        self.overslept |= overslept(&running, self.options.lease_clock.now());
        // Recorded against the outputs, the attempt ended and the
        // invocation ready again behind guard 8. The command is idempotent
        // per fence, so an unknown commit is simply repeated. It is never
        // part of a group.
        self.flush()?;
        loop {
            match self
                .engine
                .return_unavailable(&running.fence, &done.unavailable)
            {
                Ok(()) => {
                    self.report.inputs_unavailable += 1;
                    return Ok(());
                }
                Err(Error::CommitUnknown | Error::Store(StoreError::Transient(_))) => {
                    thread::sleep(MIN_IDLE);
                }
                Err(Error::Rejected(Rejection::Inactive)) => return Err(ExecError::Inactive),
                // The fence is no longer current: the loss policy decides.
                Err(Error::Rejected(_)) => {
                    self.report.lost += 1;
                    return Ok(());
                }
                Err(error) => return Err(error.into()),
            }
        }
    }

    /// Release an attempt whose body this worker never started because its
    /// lease ended first: the store accepts it while no recovery has settled
    /// the attempt, and the task is claimable again; otherwise the fence is
    /// stale and the attempt is lost, as after any lease that ended. The
    /// command is idempotent per fence, so an unknown commit is simply
    /// repeated. It is never part of a group.
    fn release_unstarted(&mut self, attempt: &str) -> Result<(), ExecError> {
        let Some(running) = self.running.remove(attempt) else {
            return Ok(());
        };
        self.overslept |= overslept(&running, self.options.lease_clock.now());
        self.flush()?;
        loop {
            match self.engine.release_unstarted(&running.fence) {
                Ok(()) => {
                    self.report.released += 1;
                    return Ok(());
                }
                Err(Error::CommitUnknown | Error::Store(StoreError::Transient(_))) => {
                    thread::sleep(MIN_IDLE);
                }
                Err(Error::Rejected(Rejection::Inactive)) => return Err(ExecError::Inactive),
                // Settled by a recovery: the loss policy decided.
                Err(Error::Rejected(_)) => {
                    self.report.lost += 1;
                    return Ok(());
                }
                Err(error) => return Err(error.into()),
            }
        }
    }

    /// A body returned: build the envelope, retain it and complete.
    fn finish(
        &mut self,
        attempt: &str,
        outcome: Outcome,
        placed: Option<Placed>,
    ) -> Result<(), ExecError> {
        let Some(running) = self.running.remove(attempt) else {
            return Ok(());
        };
        self.overslept |= overslept(&running, self.options.lease_clock.now());
        let failed = |class: &str, body_started, report: AttemptReport| {
            (
                Status::Failed {
                    class: class.to_owned(),
                    body_started,
                    retry_after_ms: None,
                },
                Vec::new(),
                report,
                Vec::new(),
            )
        };
        let limits = self.engine.limits().clone();
        let paced = paced(&running.limits, &outcome);
        let mut evaluation = None;
        let mut reported_empty = Vec::new();
        let mut reported_capture = None;
        let mut reported_expanded = None;
        let (status, outputs, report, checks) = match outcome {
            Outcome::Evaluated {
                evaluation: evaluated,
                report,
            } => {
                evaluation = Some(evaluated);
                (Status::Succeeded, Vec::new(), report, Vec::new())
            }
            Outcome::Deferred {
                delay_ms, report, ..
            } => return self.deferral(running, delay_ms, placed, report, paced),
            Outcome::Stopped(StopReason::LeaseLost) => {
                self.report.lost += 1;
                return Ok(());
            }
            Outcome::LeaseEndedBeforeStart => {
                self.running.insert(attempt.to_owned(), running);
                return self.release_unstarted(attempt);
            }
            Outcome::Stopped(StopReason::Interrupted) => {
                self.report.abandoned += 1;
                return Ok(());
            }
            Outcome::Stopped(StopReason::Timeout) => failed(
                class::TIMEOUT,
                BodyStarted::Yes,
                worker_note("the attempt timeout elapsed"),
            ),
            Outcome::Stopped(StopReason::Deadline) => failed(
                class::DEADLINE,
                BodyStarted::Yes,
                worker_note("the task deadline passed while the body ran"),
            ),
            Outcome::Throttled {
                retry_after_ms,
                report,
            } => (
                Status::Failed {
                    class: class::THROTTLED.to_owned(),
                    body_started: BodyStarted::Yes,
                    retry_after_ms: retry_after_ms
                        .map(|ms| ms.min(flow_engine::retry::MAX_DELAY_MS)),
                },
                Vec::new(),
                report,
                Vec::new(),
            ),
            Outcome::Failed {
                class,
                body_started,
                report,
            } if valid_key(&class) => failed(&class, body_started, report),
            Outcome::Failed { body_started, .. } => failed(
                class::TASK,
                body_started,
                worker_note("the program reported a malformed failure class"),
            ),
            Outcome::Succeeded { capture: None, .. } if running.captures => failed(
                "output_contract",
                BodyStarted::Yes,
                worker_note("a task that captures from a source returned no capture"),
            ),
            Outcome::Succeeded {
                outputs,
                report,
                checks,
                empty,
                capture,
                expanded,
            } => {
                reported_expanded = expanded;
                reported_empty = empty;
                reported_capture = capture.filter(|_| running.captures);
                let placed = placed.unwrap_or_else(|| {
                    place_outputs(
                        &self.options.artifacts,
                        &limits,
                        &running.outputs,
                        outputs,
                        running.generation.observed_schema,
                    )
                });
                match placed {
                    Placed::Outputs(outputs) => (Status::Succeeded, outputs, report, checks),
                    // Never built for a success.
                    Placed::Checkpoint(_) => failed(
                        "output_contract",
                        BodyStarted::Yes,
                        worker_note("the body returned no output"),
                    ),
                    Placed::TooLarge => failed(
                        "output_too_large",
                        BodyStarted::Yes,
                        worker_note(if self.options.artifacts.is_empty() {
                            "an output exceeds the inline value limit and no artifact store is configured"
                        } else {
                            "an output exceeds the largest storable value"
                        }),
                    ),
                    Placed::Undeclared => failed(
                        "output_contract",
                        BodyStarted::Yes,
                        worker_note("the body returned an undeclared output slot"),
                    ),
                    // Nothing was committed: bytes that may have been
                    // written are an orphan, never an output.
                    Placed::StoreFailed => failed(
                        class::ARTIFACT_STORE,
                        BodyStarted::Yes,
                        worker_note("an output could not be made durable in the artifact store"),
                    ),
                }
            }
        };
        // What a success's body confirmed of its consumer ports and the
        // slots it returned unchanged, as it reports its pacing.
        let consumption = report
            .consumption
            .clone()
            .filter(|consumption| status == Status::Succeeded && !consumption.is_empty());
        let mut envelope = Envelope {
            commit: blob_digest(
                format!("rustflow/commit/v2\0{}", running.fence.attempt).as_bytes(),
            ),
            fence: running.fence,
            status,
            outputs,
            // Failure text and measurements the settings do not keep never
            // leave the worker.
            report: encode_report(&running.generation.report(report), limits.report_bytes),
            checks,
            evaluation,
            empty: reported_empty,
            paced,
            capture: reported_capture,
            consumption,
            expanded: None,
        };
        if envelope.status == Status::Succeeded {
            envelope.expanded = reported_expanded;
        }
        let too_many = envelope
            .expanded
            .as_ref()
            .is_some_and(|expanded| !expanded.is_well_formed(&limits));
        if too_many {
            // More children than the deployment seals for one producer.
            envelope.status = Status::Failed {
                class: flow_engine::expansion::FAILURE_INVALID.into(),
                body_started: BodyStarted::Yes,
                retry_after_ms: None,
            };
            envelope.outputs.clear();
            envelope.checks.clear();
            envelope.empty.clear();
            envelope.consumption = None;
            envelope.expanded = None;
            envelope.report = encode_report(
                &running.generation.report(worker_note(
                    "the result has more rows than one expansion may have children",
                )),
                limits.report_bytes,
            );
        }
        if envelope.status == Status::Succeeded
            && let Some(why) = slice_problem(&envelope, &running.outputs, &running.output_slices)
        {
            envelope.expanded = None;
            // Established here, not left to a completion the store would
            // refuse and leave to expire.
            envelope.status = Status::Failed {
                class: "output_contract".into(),
                body_started: BodyStarted::Yes,
                retry_after_ms: None,
            };
            envelope.outputs.clear();
            envelope.checks.clear();
            envelope.empty.clear();
            envelope.consumption = None;
            envelope.report = encode_report(
                &running.generation.report(worker_note(why)),
                limits.report_bytes,
            );
        }
        if !envelope.satisfies(&running.outputs) {
            // A required slot is missing: a failure of the body, not a
            // completion the store would refuse and leave to expire.
            envelope.status = Status::Failed {
                class: "output_contract".into(),
                body_started: BodyStarted::Yes,
                retry_after_ms: None,
            };
            envelope.outputs.clear();
            envelope.checks.clear();
            envelope.empty.clear();
            envelope.evaluation = None;
            envelope.consumption = None;
            envelope.expanded = None;
            envelope.report = encode_report(
                &running
                    .generation
                    .report(worker_note("the body did not return every required output")),
                limits.report_bytes,
            );
        }
        // An accepted evaluation may have made requests: the next loop step
        // runs an automation pass at once to dispatch them.
        let evaluated = envelope.evaluation.is_some();
        if let Completed::Unknown = self.complete(&envelope)? {
            self.pending.push(envelope);
        }
        if evaluated {
            self.automation_at = None;
        }
        Ok(())
    }

    /// A body asked to defer: commit its checkpoint and wake time. A
    /// deferral that cannot be committed leaves the dispatch live under its
    /// fence, so it is recorded as a failure of the attempt instead.
    fn deferral(
        &mut self,
        running: Running,
        delay_ms: u32,
        placed: Option<Placed>,
        report: AttemptReport,
        paced: Vec<Paced>,
    ) -> Result<(), ExecError> {
        let limits = self.engine.limits().clone();
        let Some(codec_contract) = running.checkpoint_contract else {
            let why = "the task declares no checkpoint and cannot defer";
            return self.refuse(running.fence, class::DEFERRAL_REFUSED, why, paced);
        };
        let checkpoint = match placed {
            Some(Placed::Checkpoint(value)) => value,
            // Nothing was committed: bytes that may have been written are
            // an orphan, never a checkpoint.
            Some(Placed::StoreFailed) => {
                let why = "the checkpoint could not be made durable in the artifact store";
                return self.refuse(running.fence, class::ARTIFACT_STORE, why, paced);
            }
            _ => {
                let why = if self.options.artifacts.is_empty() {
                    "the checkpoint exceeds the inline value limit and no artifact store is configured"
                } else {
                    "the checkpoint exceeds the largest storable value"
                };
                return self.refuse(running.fence, class::DEFERRAL_REFUSED, why, paced);
            }
        };
        let deferral = Deferral {
            // Not the completion's commit id: a refused deferral is
            // followed by a completion of the same attempt.
            commit: blob_digest(
                format!("rustflow/commit/v2\0{}\0deferral", running.fence.attempt).as_bytes(),
            ),
            fence: running.fence,
            delay_ms,
            codec_contract,
            checkpoint,
            report: encode_report(&running.generation.report(report), limits.report_bytes),
            paced,
        };
        if !deferral.is_well_formed(&limits) {
            let why = "the deferral's delay is outside the deployment's limits";
            return self.refuse(deferral.fence, class::DEFERRAL_REFUSED, why, deferral.paced);
        }
        self.defer(deferral, false)
    }

    /// Send a deferral. `again` says this is a repeat after an unknown
    /// commit. A deferral is never part of a group.
    fn defer(&mut self, deferral: Deferral, again: bool) -> Result<(), ExecError> {
        self.flush()?;
        let mut result = self.engine.defer(&deferral);
        for _ in 0..STORE_AGAIN_ROUNDS {
            let Err(Error::StoreAgain(rows)) = &result else {
                break;
            };
            let rows = rows.clone();
            if !self.store_again(&rows)? {
                let why = "the checkpoint's object was removed by the orphan sweep";
                return self.refuse(deferral.fence, class::ARTIFACT_STORE, why, deferral.paced);
            }
            result = self.engine.defer(&deferral);
        }
        match result {
            Ok(_) => {
                self.report.deferred += 1;
                if again {
                    self.report.unknown_commits += 1;
                }
                Ok(())
            }
            Err(
                Error::CommitUnknown
                | Error::StoreAgain(_)
                | Error::Store(StoreError::Transient(_)),
            ) => {
                self.pending_deferrals.push(deferral);
                Ok(())
            }
            Err(Error::Rejected(Rejection::Inactive)) => Err(ExecError::Inactive),
            // The wake would not come before the task's deadline. The
            // dispatch is still live: the attempt fails instead.
            Err(Error::Rejected(Rejection::Conflict | Rejection::Invalid)) => {
                let why = "the deployment refused the deferral: its wake is not before the task's deadline";
                self.refuse(deferral.fence, class::DEFERRAL_REFUSED, why, deferral.paced)
            }
            // The fence is no longer current: the loss policy decides.
            Err(Error::Rejected(_)) => {
                self.report.lost += 1;
                self.report.rejected += 1;
                Ok(())
            }
            Err(error) => Err(error.into()),
        }
    }

    /// Record a failure of a started body in place of what it returned.
    fn refuse(
        &mut self,
        fence: Fence,
        class: &str,
        why: &str,
        paced: Vec<Paced>,
    ) -> Result<(), ExecError> {
        let limits = self.engine.limits().clone();
        let envelope = Envelope {
            commit: blob_digest(format!("rustflow/commit/v2\0{}", fence.attempt).as_bytes()),
            fence,
            status: Status::Failed {
                class: class.to_owned(),
                body_started: BodyStarted::Yes,
                retry_after_ms: None,
            },
            outputs: Vec::new(),
            report: encode_report(&worker_note(why), limits.report_bytes),
            checks: Vec::new(),
            evaluation: None,
            empty: Vec::new(),
            paced,
            capture: None,
            consumption: None,
            expanded: None,
        };
        if let Completed::Unknown = self.complete(&envelope)? {
            self.pending.push(envelope);
        }
        Ok(())
    }

    fn complete(&mut self, envelope: &Envelope) -> Result<Completed, ExecError> {
        let mut grouped = self.join()?;
        let span = trace::start();
        let mut result = self.engine.complete(envelope);
        trace::end(span, "complete", Some(&envelope.fence.attempt));
        // A completion sent again after the orphan sweep's confirmations
        // or in place of a superseded capture goes on outside the group:
        // those confirmations commit on their own.
        if grouped
            && matches!(
                result,
                Err(Error::StoreAgain(_) | Error::SourceSuperseded(_))
            )
        {
            self.flush()?;
            grouped = false;
        }
        // Values whose objects the orphan sweep is removing: kept when the
        // objects are confirmed and recorded, else the attempt fails as a
        // store failure and the retry policy decides.
        for _ in 0..STORE_AGAIN_ROUNDS {
            let Err(Error::StoreAgain(rows)) = &result else {
                break;
            };
            let rows = rows.clone();
            if !self.store_again(&rows)? {
                let failure = Envelope {
                    commit: envelope.commit.clone(),
                    fence: envelope.fence.clone(),
                    status: Status::Failed {
                        class: class::ARTIFACT_STORE.to_owned(),
                        body_started: BodyStarted::Yes,
                        retry_after_ms: None,
                    },
                    outputs: Vec::new(),
                    report: encode_report(
                        &worker_note("an output's object was removed by the orphan sweep"),
                        self.engine.limits().report_bytes,
                    ),
                    checks: Vec::new(),
                    evaluation: None,
                    empty: Vec::new(),
                    paced: envelope.paced.clone(),
                    capture: None,
                    consumption: None,
                    expanded: None,
                };
                result = self.engine.complete(&failure);
                break;
            }
            result = self.engine.complete(envelope);
        }
        // The source moved since the claim (an operator reset): nothing
        // was written, and the attempt fails so its retry policy decides.
        if let Err(Error::SourceSuperseded(why)) = &result {
            let failure = Envelope {
                commit: envelope.commit.clone(),
                fence: envelope.fence.clone(),
                status: Status::Failed {
                    class: flow_engine::sources::FAILURE_SOURCE_SUPERSEDED.to_owned(),
                    body_started: BodyStarted::Yes,
                    retry_after_ms: None,
                },
                outputs: Vec::new(),
                report: encode_report(&worker_note(why), self.engine.limits().report_bytes),
                checks: Vec::new(),
                evaluation: None,
                empty: Vec::new(),
                paced: envelope.paced.clone(),
                capture: None,
                consumption: None,
                expanded: None,
            };
            result = self.engine.complete(&failure);
        }
        match result {
            // Counted when the group commits, or left to be decided by
            // identity when its commit is unknown.
            Ok(receipt) if grouped => {
                self.group
                    .accepted
                    .push((envelope.clone(), receipt.completion.status));
                Ok(Completed::Accepted)
            }
            Ok(receipt) => {
                self.count(receipt.completion.status);
                Ok(Completed::Accepted)
            }
            // A sweep row changed while it was confirmed: try again later.
            Err(
                Error::CommitUnknown
                | Error::StoreAgain(_)
                | Error::Store(StoreError::Transient(_)),
            ) => Ok(Completed::Unknown),
            Err(Error::Rejected(Rejection::Inactive)) => Err(ExecError::Inactive),
            // The fence is no longer current, or the store holds a different
            // outcome under this commit: either way this one is not accepted.
            Err(Error::Rejected(_)) => {
                self.report.lost += 1;
                self.report.rejected += 1;
                Ok(Completed::Lost)
            }
            Err(error) => Err(error.into()),
        }
    }

    /// Decide retained envelopes by identity: a stored receipt settles it;
    /// without one the identical envelope is completed again.
    fn resolve_pending(&mut self) -> Result<bool, ExecError> {
        if !self.undecided() {
            return Ok(false);
        }
        // Lookups and repeats are never part of a group.
        self.flush()?;
        let mut decided = false;
        let undecided = std::mem::take(&mut self.pending_deferrals);
        let before = undecided.len();
        for deferral in undecided {
            // The same command reads its own acknowledgement back.
            self.defer(deferral, true)?;
        }
        decided |= self.pending_deferrals.len() < before;
        for envelope in std::mem::take(&mut self.pending) {
            let stored = match busy(self.engine.lookup(&envelope.commit)) {
                Ok(found) => found,
                Err(Error::CommitUnknown) => None,
                Err(error) => return Err(error.into()),
            };
            match stored {
                // The store was busy: ask again next time.
                None => self.pending.push(envelope),
                Some(Some(receipt)) => {
                    decided = true;
                    if receipt.completion == envelope.completion() {
                        self.report.unknown_commits += 1;
                        self.count(receipt.completion.status);
                    } else {
                        self.report.lost += 1;
                    }
                }
                Some(None) => match self.complete(&envelope)? {
                    Completed::Unknown => self.pending.push(envelope),
                    Completed::Accepted => {
                        self.report.unknown_commits += 1;
                        decided = true;
                    }
                    Completed::Lost => decided = true,
                },
            }
        }
        Ok(decided)
    }

    /// Stop every body and leave its attempt to the loss policy.
    fn abandon(&mut self) {
        if let Some(done) = self.arrived.take()
            && self.running.remove(&done.attempt).is_some()
        {
            self.report.abandoned += 1;
        }
        self.jobs = None;
        for running in self.running.values() {
            running.stop.interrupt();
        }
        let until = Instant::now() + STOP_GRACE;
        while !self.running.is_empty() {
            let left = until.saturating_duration_since(Instant::now());
            match self.done.recv_timeout(left) {
                Ok(done) => {
                    if self.running.remove(&done.attempt).is_some() {
                        self.report.abandoned += 1;
                    }
                }
                Err(_) => break,
            }
        }
        self.report.abandoned += self.running.len() as u64;
        self.running.clear();
        self.report.abandoned += (self.pending.len() + self.pending_deferrals.len()) as u64;
        self.pending.clear();
        self.pending_deferrals.clear();
    }
}

/// The stored report: the attempt report as JSON, or nothing when it is
/// empty or would not fit.
fn encode_report(report: &AttemptReport, limit: usize) -> Vec<u8> {
    if report.is_empty() || !report.is_valid() {
        return Vec::new();
    }
    match serde_json::to_vec(report) {
        Ok(bytes) if bytes.len() <= limit => bytes,
        _ => Vec::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicBool;

    fn watched(beat_ago: Duration, ended_ago: Option<Duration>) -> bool {
        let now = Instant::now();
        let watch = Arc::new(Mutex::new(Watch {
            beat: now - beat_ago,
            held_until: ended_ago.map(|ago| now - ago),
        }));
        let called = Arc::new(AtomicBool::new(false));
        let flag = called.clone();
        let hook = StallHook(Arc::new(move || flag.store(true, Ordering::SeqCst)));
        let (quit, quitting) = mpsc::channel();
        let lease = Duration::from_secs(1);
        let guard = thread::spawn(move || guard(watch, lease, hook, quitting));
        thread::sleep(GUARD_TICK * 3);
        drop(quit);
        guard.join().unwrap();
        called.load(Ordering::SeqCst)
    }

    #[test]
    fn a_success_names_each_requested_slice_once() {
        use flow_engine::OutputSlice;
        let contract = |slot: &str, keyed| SlotContract {
            slot: slot.into(),
            codec_contract: "sha256:c".into(),
            required: true,
            keyed,
        };
        let declared = [contract("asset_00", true), contract("asset_01", false)];
        let port = |reported| OutputSlices {
            asset: "sales:daily".into(),
            slot: "asset_00".into(),
            domain: "daily".into(),
            reported,
            slices: ["2024-01-01", "2024-01-02"]
                .map(|key| OutputSlice {
                    key: key.into(),
                    window: None,
                })
                .to_vec(),
        };
        let check = |names: &[&str], reported| {
            instance_problem(names.iter().copied(), &declared, &[port(reported)])
        };
        // A value or an empty report per requested slice, and the plain slot.
        assert_eq!(
            check(
                &["asset_00@2024-01-01", "asset_01", "asset_00@2024-01-02"],
                false
            ),
            None
        );
        assert_eq!(
            check(&["asset_00@2024-01-01", "asset_01"], false),
            Some("the body did not return every requested partition (a value or EMPTY)")
        );
        assert_eq!(
            check(
                &[
                    "asset_00@2024-01-01",
                    "asset_00@2024-01-02",
                    "asset_00@2024-01-03"
                ],
                false
            ),
            Some("the body returned a partition its run did not request")
        );
        // A reported port lands the slices its body reports, any of them.
        assert_eq!(check(&["asset_00@2024-01-03"], true), None);
        assert_eq!(
            check(&["asset_00@2024-01-01", "asset_00@2024-01-01"], false),
            Some("the body reported one output slice twice")
        );
        assert_eq!(
            check(&["asset_00"], false),
            Some("the body reported a partitioned output without its partition")
        );
        assert_eq!(
            check(&["asset_01@2024-01-01"], false),
            Some("the body reported a partitioned output without its partition")
        );
        assert_eq!(
            check(&["asset_02"], false),
            Some("the body reported an undeclared output slot")
        );
    }

    #[test]
    fn the_stall_guard_reports_only_a_stuck_coordinator_past_a_held_lease() {
        let long = STALL_GRACE + Duration::from_secs(2);
        // Stuck for longer than a lease, after a held lease ended.
        assert!(watched(long, Some(long)));
        // A coordinator that began a step recently is not stalled.
        assert!(!watched(Duration::ZERO, Some(long)));
        // Holding no lease, nothing can outlive one.
        assert!(!watched(long, None));
        // The held lease ended less than the grace ago.
        assert!(!watched(long, Some(Duration::from_millis(10))));
    }

    #[test]
    fn the_stall_guard_does_not_report_a_whole_process_that_was_stopped() {
        let lease = Duration::from_secs(15);
        let start = Instant::now();
        let watch = Watch {
            beat: start,
            held_until: Some(start + Duration::from_secs(10)),
        };
        let mut looks = Looks::new(start);
        assert!(!looks.stalled(&watch, start + GUARD_TICK, lease));
        // The process (guard and coordinator) was stopped for a minute: the
        // held lease ended and the step began long ago, but the coordinator
        // has not run since. The guard's first look after the stop does not
        // report it.
        let resumed = start + Duration::from_secs(60);
        assert!(!looks.stalled(&watch, resumed, lease));
        // Running again on time, the coordinator is reported once it stays
        // inside that step for a lease after it resumed.
        let mut now = resumed;
        while now < resumed + lease - GUARD_TICK {
            now += GUARD_TICK;
            assert!(!looks.stalled(&watch, now, lease));
        }
        now += GUARD_TICK * 2;
        assert!(looks.stalled(&watch, now, lease));
        // A coordinator that began a step after it resumed is measured from
        // that step.
        let mut looks = Looks::new(start);
        let beat = Watch {
            beat: resumed + Duration::from_secs(1),
            held_until: watch.held_until,
        };
        assert!(!looks.stalled(&beat, resumed, lease));
        assert!(!looks.stalled(&beat, resumed + lease, lease));
    }
}
