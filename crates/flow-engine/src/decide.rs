//! The lifecycle decisions: pure functions from loaded rows to a verdict and
//! the mutations that carry it out. No SQL, no backend names, no clock other
//! than the `now_ms` a context carries.

use crate::eligibility::{self, Ineligibility};
use crate::envelope::{BodyStarted, Deferral, Deferred, Envelope, Status};
use crate::evidence::{Response, Truth};
use crate::generation::GenerationSettings;
use crate::plan::SlotContract;
use crate::protect;
use crate::retry::RetryPolicy;
use crate::trigger::{self, Readiness};
use flow_model::identity::blob_digest;
use flow_model::native_task::{
    Cancellation, Completion, Deployment, Fence, Invocation, InvocationId, LossPolicy,
    OutcomeStatus, PredecessorEvidence, Receipt, Recovery, Rejection,
};
use flow_store_api::orders::OrderDecisionKind;
use flow_store_api::partitions::{
    AssetInputContext, AssetInputRow, AssetInputState, MissingPolicy, PartitionMutation,
    SliceWindow,
};
use flow_store_api::*;

/// A dispatch that holds a slot of a named limit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LimitHolder {
    pub run: String,
    pub task: String,
    pub epoch: i64,
    /// Retained by an unresolved recovery hold.
    pub held: bool,
}

/// Why a claimable-looking invocation is not admitted now. Nothing is written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Wait {
    RunNotSealed,
    RunCancelled,
    CancelRequested,
    State(InvocationState),
    NotBefore(i64),
    Predecessors,
    RunBudget {
        running: i64,
        limit: i64,
    },
    /// The run's flow has `limit` active runs ahead of it (its
    /// `max-active-runs`): none of its tasks is admitted until fewer are.
    RunLimit {
        flow: String,
        active: i64,
        limit: i64,
    },
    /// Another transaction is deciding an admission of the run's flow right
    /// now.
    RunLimitBusy,
    /// A named limit the task is a member of has no free slot: `held`
    /// dispatches of other invocations hold its `slots`. A `ready` or
    /// `retry_wait` invocation is parked with a waiter row
    /// ([`ClaimDecision::Park`]) and woken when a slot is freed.
    /// `holders` names some of them, for a report.
    Limit {
        limit: String,
        slots: i64,
        held: i64,
        holders: Vec<LimitHolder>,
    },
    /// A named limit the task is a member of does not admit one more unit
    /// of its rate before `due_ms`. A `ready` or `retry_wait` invocation
    /// is parked until then, behind the waiters ahead of it. Nothing was
    /// spent.
    LimitRate {
        limit: String,
        /// `COUNT/PERIOD`, as the limit is shown.
        rate: String,
        interval_ms: i64,
        burst: i64,
        due_ms: i64,
    },
    /// A named limit the task is a member of is paused: until `until_ms`,
    /// or until it is resumed (`None`). A `ready` or `retry_wait`
    /// invocation is parked with a waiter row; a resume wakes it.
    LimitPaused {
        limit: String,
        until_ms: Option<i64>,
        paused_at_ms: Option<i64>,
        reason: Option<String>,
    },
    /// Another transaction is deciding one of the task's limits right now.
    LimitBusy,
    /// Another transaction is deciding one of the declared scopes right now.
    ScopeBusy,
    /// A declared write scope is reserved by a running dispatch of another
    /// invocation, or retained by its unresolved hold.
    ScopeReserved {
        scope: ScopeKey,
        run: String,
        task: String,
        held: bool,
    },
    /// A once-only admission of an overlapping target is retained. It is
    /// never consumed a second time without a recorded resolution.
    OnceAdmitted {
        scope: ScopeKey,
        run: String,
        task: String,
    },
    /// The bytes of a committed input were found unavailable and that is
    /// recorded. Nothing is dispatched until a verification clears the record.
    InputUnavailable {
        predecessor: String,
        slot: String,
        commit: String,
        fault: InputFault,
    },
    /// Guard 9: the task's gate is not true. `subject` is the decisive
    /// leaf's (`task:NAME`, `asset:KEY`, `previous:STREAM`); `reason` is
    /// `pending` (its outcome is still to come, `held` when a recovery
    /// hold retains it), `no_start_boundary` (the stream has no start),
    /// `missing` (nobody requested the previous position) or
    /// `unsatisfied` (definitively false under `otherwise: wait`, so it
    /// waits for a repair). A `ready` invocation is parked
    /// ([`ClaimDecision::Park`]).
    Gate {
        subject: String,
        reason: &'static str,
        held: bool,
    },
    /// Guard 8: an asset input port with `missing: wait` has required
    /// slices with no record at the invocation's first admission. `keys`
    /// names them (at most [`MISSING_NAMED`]); `count` is how many. A
    /// `ready` invocation is parked ([`ClaimDecision::Park`]) like a gate
    /// wait; nothing is pinned until it is admitted.
    InputMissing {
        parameter: String,
        asset: String,
        keys: Vec<String>,
        count: usize,
    },
    /// Guard 8: an `arrival` consumer port's consumer has versions
    /// admitted to another invocation ([`crate::consumers`]); the oldest
    /// pending versions are given to one invocation at a time.
    ConsumerHeld {
        consumer: String,
        run: String,
        task: String,
    },
}

/// The most missing keys a [`Wait::InputMissing`] names.
pub const MISSING_NAMED: usize = 16;

/// `failure` of an invocation settled `failed` at its first admission
/// because an asset input port with `missing: fail` (the default) has
/// required slices with no record. User code did not run.
pub const FAILURE_INPUT_MISSING: &str = "input_missing";

/// Why this worker may not claim at all (guard 1), or may not claim this
/// task (guards 5 and 6; the task stays `ready` for other workers).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Refusal {
    DeploymentInactive,
    WorkerNotRegistered,
    WorkerOfOtherIncarnation,
    /// A drain was requested for this worker incarnation: it admits nothing
    /// new. Attempts it already holds keep their fences.
    WorkerDraining,
    /// This worker incarnation exited (its own clean exit, or a later
    /// registration of its named logical slot after its heartbeat expired):
    /// it admits nothing again. Attempts it holds keep their fences.
    WorkerExited,
    /// Guard 5: the worker's capability, the task's requirements or the
    /// current route policy exclude this worker. Nothing is consumed.
    Ineligible(Vec<Ineligibility>),
    /// Guard 6: the task belongs to an owned domain whose current owner
    /// generation is not this worker's. `owner` is `None` while unassigned.
    NotDomainOwner {
        domain: String,
        generation: Option<i64>,
        owner: Option<String>,
    },
    /// Guard 5, soft: the task prefers other workers and its fallback delay
    /// has not passed on the database clock. Any eligible worker may claim
    /// it from `fallback_at_ms`.
    NotPreferred {
        fallback_at_ms: i64,
    },
    /// Guard 8: an input is in an artifact store this worker's capability
    /// does not register. The invocation stays ready for a worker that can
    /// read it.
    InputUnreachable,
}

impl Refusal {
    /// A refusal of this task only: other workers may still claim it.
    pub fn is_per_task(&self) -> bool {
        matches!(
            self,
            Self::Ineligible(_)
                | Self::NotPreferred { .. }
                | Self::NotDomainOwner { .. }
                | Self::InputUnreachable
        )
    }
}

/// A terminal transition decided at claim time; user code does not run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Settlement {
    DeadlinePassed,
    Skipped,
    UpstreamFailed,
    /// Guard 9: the gate is definitively false under `otherwise: skip`.
    /// `skipped` with `failure = "gate_unsatisfied"` and a decision row.
    GateSkipped,
    /// Guard 9: the gate is definitively false under `otherwise: fail`.
    /// `upstream_failed` with `failure = "gate_failed"` and a decision row.
    GateFailed,
    /// Guard 8: a required input slice of a `missing: fail` port has no
    /// record at the first admission. `failed` with failure
    /// [`FAILURE_INPUT_MISSING`] at an unchanged epoch; nothing is pinned.
    InputMissing,
    /// Guard 8: the consumer ports have nothing pending at the first
    /// admission and none allows an empty selection. `skipped` with
    /// failure [`crate::consumers::FAILURE_NOTHING_PENDING`].
    NothingPending,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Verdict {
    Admit,
    Wait(Wait),
    Refuse(Refusal),
    Settle(Settlement),
}

pub type Guard = fn(&ClaimContext) -> Verdict;

/// The fixed guard order. Guards are numbered as in the design; 11
/// belongs to a facet that has not moved to this engine yet. Guard 9 (the
/// gate) runs before the write scopes and the once admission, so a gate
/// that waits or settles reserves no scope and consumes no admission. The
/// once admission is last, so an earlier refusal never consumes it.
pub const GUARDS: &[(&str, Guard)] = &[
    ("1 deployment and worker", guard_deployment),
    ("2 run and invocation state", guard_state),
    ("3 deadline", guard_deadline),
    ("4 dependencies", guard_dependencies),
    ("5 eligibility", guard_eligibility),
    ("6 owned domain", guard_domain),
    ("7 budgets", guard_budget),
    ("8 input availability", guard_inputs),
    ("9 evidence and order", guard_gate),
    ("10 write scopes", guard_reservation),
    ("12 once admission", guard_once),
];

fn guard_deployment(ctx: &ClaimContext) -> Verdict {
    match &ctx.worker {
        _ if !ctx.deployment.active => Verdict::Refuse(Refusal::DeploymentInactive),
        None => Verdict::Refuse(Refusal::WorkerNotRegistered),
        Some(worker) if worker.deployment_incarnation != ctx.deployment.incarnation => {
            Verdict::Refuse(Refusal::WorkerOfOtherIncarnation)
        }
        Some(worker) if worker.exited_at_ms.is_some() => Verdict::Refuse(Refusal::WorkerExited),
        Some(worker) if worker.drain_requested_at_ms.is_some() => {
            Verdict::Refuse(Refusal::WorkerDraining)
        }
        Some(_) => Verdict::Admit,
    }
}

fn guard_state(ctx: &ClaimContext) -> Verdict {
    let row = &ctx.invocation;
    Verdict::Wait(if !ctx.run.sealed {
        Wait::RunNotSealed
    } else if ctx.run.cancel_requested_at_ms.is_some() {
        Wait::RunCancelled
    } else if row.cancel_requested {
        Wait::CancelRequested
    } else if !row.state.is_claimable() {
        Wait::State(row.state)
    } else if row.not_before_ms > ctx.now_ms {
        Wait::NotBefore(row.not_before_ms)
    } else {
        return Verdict::Admit;
    })
}

fn guard_deadline(ctx: &ClaimContext) -> Verdict {
    match ctx.invocation.deadline_at_ms {
        Some(deadline) if deadline <= ctx.now_ms => Verdict::Settle(Settlement::DeadlinePassed),
        _ => Verdict::Admit,
    }
}

/// The trigger rule over the first edges (`binding = 0`) of a task, with
/// `asset` edges ordering only: they keep a task that would be ready
/// pending until their producer is terminal, and count for nothing else.
/// An `expansion` edge counts as its producer until the producer succeeds
/// and for nothing afterwards: the `control` edges to the children the
/// success sealed count then ([`crate::expansion`]).
pub fn readiness(
    rule: TriggerRule,
    edges: impl IntoIterator<Item = (InvocationState, EdgeKind)>,
) -> Readiness {
    let counts = PredecessorCounts::of(
        edges
            .into_iter()
            .map(|(state, kind)| (kind, PredecessorOutcome::of(state))),
    );
    counted_readiness(rule, &counts)
}

/// [`readiness`] over stored [`PredecessorCounts`].
pub fn counted_readiness(rule: TriggerRule, counts: &PredecessorCounts) -> Readiness {
    match trigger::decide(rule, counts) {
        Readiness::Ready if counts.ordering > 0 => Readiness::Pending,
        decided => decided,
    }
}

fn guard_dependencies(ctx: &ClaimContext) -> Verdict {
    // A producer bound to several parameters is one dependency.
    let edges = ctx
        .predecessors
        .iter()
        .filter(|predecessor| predecessor.edge.binding == 0)
        .map(|predecessor| (predecessor.state, predecessor.edge.kind));
    match readiness(ctx.invocation.trigger_rule, edges) {
        Readiness::Ready => Verdict::Admit,
        Readiness::Pending => Verdict::Wait(Wait::Predecessors),
        Readiness::Skip => Verdict::Settle(Settlement::Skipped),
        Readiness::UpstreamFailed => Verdict::Settle(Settlement::UpstreamFailed),
    }
}

fn guard_eligibility(ctx: &ClaimContext) -> Verdict {
    let Some(worker) = &ctx.worker else {
        return Verdict::Refuse(Refusal::WorkerNotRegistered);
    };
    let eligibility = eligibility::evaluate(&ctx.invocation, worker, &ctx.placement);
    if !eligibility.reasons.is_empty() {
        return Verdict::Refuse(Refusal::Ineligible(eligibility.reasons));
    }
    match eligibility.preference {
        Some(preference) if !preference.preferred => {
            let fallback_at_ms =
                ready_at_ms(ctx).saturating_add(i64::from(preference.fallback_after_ms));
            if ctx.now_ms < fallback_at_ms {
                Verdict::Refuse(Refusal::NotPreferred { fallback_at_ms })
            } else {
                Verdict::Admit
            }
        }
        _ => Verdict::Admit,
    }
}

/// When the invocation last became ready: its own not-before instant or
/// its latest predecessor acceptance, whichever is later.
pub fn ready_at_ms(ctx: &ClaimContext) -> i64 {
    ctx.predecessors
        .iter()
        .filter_map(|predecessor| predecessor.acceptance.as_ref())
        .map(|accepted| accepted.accepted_at_ms)
        .fold(ctx.invocation.not_before_ms, i64::max)
}

/// The owned-domain row this admission is under, or the refusal.
fn owned_domain(ctx: &ClaimContext) -> Result<Option<&DomainRow>, Refusal> {
    let Some(worker) = &ctx.worker else {
        return Err(Refusal::WorkerNotRegistered);
    };
    let eligibility = eligibility::evaluate(&ctx.invocation, worker, &ctx.placement);
    let Some(domain) = eligibility.domain else {
        return Ok(None);
    };
    match eligibility::domain_owner(&domain, &ctx.placement.domains, worker) {
        None => Ok(ctx.placement.domains.iter().find(|row| row.name == domain)),
        Some(row) => Err(Refusal::NotDomainOwner {
            domain,
            generation: row.map(|row| row.generation),
            owner: row.and_then(|row| row.owner.clone()),
        }),
    }
}

fn guard_domain(ctx: &ClaimContext) -> Verdict {
    match owned_domain(ctx) {
        Ok(_) => Verdict::Admit,
        Err(refusal) => Verdict::Refuse(refusal),
    }
}

pub(crate) fn guard_budget(ctx: &ClaimContext) -> Verdict {
    // The flow's active-run limit: a run that has started keeps running; a
    // run that has not starts once fewer than the limit are ahead of it.
    if let Some(limit) = &ctx.run_limit {
        match limit.admission {
            None => return Verdict::Wait(Wait::RunLimitBusy),
            Some(admission) if !admission.started && admission.ahead >= limit.max_active => {
                return Verdict::Wait(Wait::RunLimit {
                    flow: limit.flow.clone(),
                    active: admission.ahead,
                    limit: limit.max_active,
                });
            }
            Some(_) => {}
        }
    }
    match ctx.run.max_running {
        Some(limit) if ctx.run_running >= limit => Verdict::Wait(Wait::RunBudget {
            running: ctx.run_running,
            limit,
        }),
        _ => guard_limits(ctx),
    }
}

/// Guard 7's named limits: no limit the task is a member of is paused,
/// each has a slot that no other invocation's dispatch holds, and each
/// admits one more unit of its rate now. The invocation's own
/// reservations (a deferral's) never count against it. A pause is
/// reported before a full limit and a full limit before a rate: a task
/// that finds no slot is never parked for a rate. Of several rates the
/// one whose unit comes last is reported.
pub(crate) fn guard_limits(ctx: &ClaimContext) -> Verdict {
    use flow_store_api::limits::PAUSE_OPEN;
    if ctx.limits.contended {
        return Verdict::Wait(Wait::LimitBusy);
    }
    let standings = &ctx.limits.standings;
    if let Some(paused) = standings.iter().find(|s| s.row.paused(ctx.now_ms)) {
        let record = paused
            .row
            .pause
            .as_deref()
            .and_then(crate::limits::PauseRecord::parse);
        return Verdict::Wait(Wait::LimitPaused {
            limit: paused.row.name.clone(),
            until_ms: paused
                .row
                .paused_until_ms
                .filter(|until| *until != PAUSE_OPEN),
            paused_at_ms: record.as_ref().map(|record| record.at_ms),
            reason: record.and_then(|record| record.reason),
        });
    }
    if let Some((full, slots)) = standings.iter().find_map(|standing| {
        let slots = standing.row.slots?;
        (standing.others >= slots).then_some((standing, slots))
    }) {
        return Verdict::Wait(Wait::Limit {
            limit: full.row.name.clone(),
            slots,
            held: full.others,
            holders: full
                .holders
                .iter()
                .map(|row| LimitHolder {
                    run: row.run.clone(),
                    task: row.task.clone(),
                    epoch: row.epoch,
                    held: row.state == ReservationState::Held,
                })
                .collect(),
        });
    }
    // The latest of the due times: the task is parked once, at the time
    // every one of its rates admits it.
    let early = standings.iter().filter_map(|standing| {
        let due_ms = standing.row.due_ms().filter(|due| ctx.now_ms < *due)?;
        Some((standing, standing.row.rate?, due_ms))
    });
    match early.max_by_key(|(_, _, due_ms)| *due_ms) {
        Some((early, rate, due_ms)) => Verdict::Wait(Wait::LimitRate {
            limit: early.row.name.clone(),
            rate: crate::limits::rate_text(&rate),
            interval_ms: rate.interval_ms(),
            burst: early.row.burst,
            due_ms,
        }),
        None => Verdict::Admit,
    }
}

/// The capability key under which a worker registers the identities of the
/// artifact stores it can read: `{"artifact_stores": ["<identity>", ...]}`.
pub const CAPABILITY_ARTIFACT_STORES: &str = "artifact_stores";

/// The artifact stores a registered capability document names.
pub fn reachable_stores(capability: &str) -> Vec<String> {
    serde_json::from_str::<serde_json::Value>(capability)
        .ok()
        .and_then(|document| {
            document
                .get(CAPABILITY_ARTIFACT_STORES)?
                .as_array()
                .map(|stores| {
                    stores
                        .iter()
                        .filter_map(|store| store.as_str().map(str::to_owned))
                        .collect()
                })
        })
        .unwrap_or_default()
}

/// The accepted output a data edge binds, when its predecessor succeeded
/// and produced the slot.
fn bound_output<'a>(inputs: &'a InputContext, predecessor: &Predecessor) -> Option<&'a OutputHead> {
    let edge = &predecessor.edge;
    match (&predecessor.acceptance, predecessor.state, &edge.slot) {
        (Some(accepted), InvocationState::Succeeded, Some(slot)) if edge.kind == EdgeKind::Data => {
            inputs.output(&accepted.commit, slot)
        }
        _ => None,
    }
}

/// Guard 8. An input is the accepted output a data edge binds. Whether a
/// predecessor's outcome lets the task run at all is guard 4's decision;
/// this guard only looks at values that exist. A recorded unavailability
/// makes every consumer wait, whichever worker asks; a value in a store the
/// asking worker cannot read refuses that worker only.
fn guard_inputs(ctx: &ClaimContext) -> Verdict {
    if let Some(verdict) = missing_inputs(&ctx.asset_inputs) {
        return verdict;
    }
    if let Some(verdict) = crate::consumers::guard(ctx) {
        return verdict;
    }
    // A consumer port's versions are inputs like pinned slices.
    for port in &ctx.consumers.ports {
        let versions = port
            .pinned
            .iter()
            .map(|row| (&row.commit, &row.slot, &row.asset))
            .chain(
                port.pending
                    .iter()
                    .map(|row| (&row.commit, &row.slot, &row.asset)),
            );
        for (commit, slot, asset) in versions {
            if let Some(record) = ctx.inputs.open(commit, slot) {
                return Verdict::Wait(Wait::InputUnavailable {
                    predecessor: format!("asset:{asset}"),
                    slot: slot.clone(),
                    commit: commit.clone(),
                    fault: record.fault,
                });
            }
        }
    }
    let mut reachable: Option<Vec<String>> = None;
    let mut unreachable = false;
    for row in ctx
        .asset_inputs
        .rows()
        .filter(|row| row.state == AssetInputState::Bound)
    {
        let (Some(commit), Some(slot)) = (&row.commit, &row.slot) else {
            continue;
        };
        if let Some(record) = ctx.inputs.open(commit, slot) {
            return Verdict::Wait(Wait::InputUnavailable {
                predecessor: format!("asset:{}", row.asset),
                slot: slot.clone(),
                commit: commit.clone(),
                fault: record.fault,
            });
        }
        if let Some(store) = ctx
            .inputs
            .output(commit, slot)
            .and_then(|o| o.store.as_ref())
        {
            let reachable = reachable.get_or_insert_with(|| {
                ctx.placement
                    .capability
                    .as_deref()
                    .map(reachable_stores)
                    .unwrap_or_default()
            });
            unreachable |= !reachable.contains(store);
        }
    }
    for predecessor in &ctx.predecessors {
        let Some(output) = bound_output(&ctx.inputs, predecessor) else {
            continue;
        };
        if let Some(record) = ctx.inputs.open(&output.commit, &output.slot) {
            return Verdict::Wait(Wait::InputUnavailable {
                predecessor: predecessor.edge.predecessor.clone(),
                slot: output.slot.clone(),
                commit: output.commit.clone(),
                fault: record.fault,
            });
        }
        if let Some(store) = &output.store {
            // The worker's current accepted capability revision, as
            // guard 5 reads it.
            let reachable = reachable.get_or_insert_with(|| {
                ctx.placement
                    .capability
                    .as_deref()
                    .map(reachable_stores)
                    .unwrap_or_default()
            });
            unreachable |= !reachable.contains(store);
        }
    }
    // The committed checkpoint is an input of the re-entry: an external one
    // must be in a store this worker reads.
    if let Some(store) = ctx.checkpoint.as_ref().and_then(|row| row.store.as_ref()) {
        let reachable = reachable.get_or_insert_with(|| {
            ctx.placement
                .capability
                .as_deref()
                .map(reachable_stores)
                .unwrap_or_default()
        });
        unreachable |= !reachable.contains(store);
    }
    if unreachable {
        Verdict::Refuse(Refusal::InputUnreachable)
    } else {
        Verdict::Admit
    }
}

/// Guard 8 on asset input ports at a first admission: a required slice
/// with no record fails the invocation (`missing: fail`, the default,
/// which wins over a wait), waits (`missing: wait`) or is admitted absent
/// (`missing: allow`). Pinned inputs never move, so a later admission
/// decides nothing here: a slice pinned `missing` stays absent.
fn missing_inputs(assets: &AssetInputContext) -> Option<Verdict> {
    if assets.pinned {
        return None;
    }
    let mut wait = None;
    for port in &assets.ports {
        let missing: Vec<&AssetInputRow> = port
            .rows
            .iter()
            .filter(|row| row.state == AssetInputState::Missing)
            .collect();
        if missing.is_empty() {
            continue;
        }
        match port.missing {
            MissingPolicy::Fail => return Some(Verdict::Settle(Settlement::InputMissing)),
            MissingPolicy::Wait => {
                wait.get_or_insert_with(|| Wait::InputMissing {
                    parameter: port.parameter.clone(),
                    asset: port.asset.clone(),
                    keys: missing
                        .iter()
                        .take(MISSING_NAMED)
                        .map(|row| row.partition_key.clone())
                        .collect(),
                    count: missing.len(),
                });
            }
            MissingPolicy::Allow => {}
        }
    }
    wait.map(Verdict::Wait)
}

/// Guard 9: the task's gate over its predecessors' facts and assets'
/// current evidence ([`crate::order`]). True admits; unknown waits; a
/// definitively false gate follows its decisive leaf's `otherwise`. A
/// stored gate that does not parse waits here; the claim refuses it as
/// corrupt.
pub(crate) fn guard_gate(ctx: &ClaimContext) -> Verdict {
    let Ok(Some((gate, node))) = crate::order::evaluate(ctx) else {
        return match crate::order::stored(ctx) {
            Ok(None) => Verdict::Admit,
            _ => Verdict::Wait(Wait::Gate {
                subject: String::new(),
                reason: "unreadable",
                held: false,
            }),
        };
    };
    let (leaf, json) = gate.decisive(&node.json);
    let wait = |reason| {
        Verdict::Wait(Wait::Gate {
            subject: leaf.subject.label(),
            reason,
            held: json["held"] == true,
        })
    };
    match node.value {
        Truth::True => Verdict::Admit,
        Truth::Unknown => wait(match json["reason"].as_str() {
            Some("no_start_boundary") => "no_start_boundary",
            Some("missing") => "missing",
            _ => "pending",
        }),
        Truth::False => match leaf.otherwise {
            Response::Wait => wait("unsatisfied"),
            Response::Skip => Verdict::Settle(Settlement::GateSkipped),
            Response::Fail => Verdict::Settle(Settlement::GateFailed),
        },
    }
}

fn guard_reservation(ctx: &ClaimContext) -> Verdict {
    if ctx.scopes.contended {
        return Verdict::Wait(Wait::ScopeBusy);
    }
    let id = &ctx.invocation.id;
    let other = ctx.scopes.reservations.iter().find(|reservation| {
        reservation.state != ReservationState::Released
            && (reservation.run != id.run || reservation.task != id.task)
    });
    match other {
        Some(reservation) => Verdict::Wait(Wait::ScopeReserved {
            scope: reservation.scope.clone(),
            run: reservation.run.clone(),
            task: reservation.task.clone(),
            held: reservation.state == ReservationState::Held,
        }),
        None => Verdict::Admit,
    }
}

fn guard_once(ctx: &ClaimContext) -> Verdict {
    let id = &ctx.invocation.id;
    let retained = ctx.scopes.once.iter().find(|once| {
        let own = once.run == id.run && once.task == id.task;
        // The owner's one recorded repeat authorisation is the only way past
        // a retained admission.
        let authorised = own && once.state == OnceState::Admitted && once.repeat_authorised;
        once.state != OnceState::Void && !authorised
    });
    match retained {
        Some(once) => Verdict::Wait(Wait::OnceAdmitted {
            scope: once.scope.clone(),
            run: once.run.clone(),
            task: once.task.clone(),
        }),
        None => Verdict::Admit,
    }
}

/// Every guard's answer, in order. `claim` acts on the first that is not
/// `Admit`; `explain` shows them all.
pub fn verdicts(ctx: &ClaimContext) -> Vec<(&'static str, Verdict)> {
    GUARDS
        .iter()
        .map(|(name, guard)| (*name, guard(ctx)))
        .collect()
}

/// One input edge as pinned at admission.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Input {
    pub edge: EdgeRow,
    pub state: InvocationState,
    /// The accepted success of the predecessor, when it has one.
    pub evidence: Option<PredecessorEvidence>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Admission {
    pub fence: Fence,
    pub invocation: Invocation,
    pub lease_until_ms: i64,
    pub deadline_at_ms: Option<i64>,
    pub attempt_timeout_ms: Option<i64>,
    pub retries_used: i64,
    /// Every edge, ordered by predecessor task.
    pub inputs: Vec<Input>,
    /// The declared output slots the completion is checked against.
    pub outputs: Vec<SlotContract>,
    /// Codec contract of the checkpoint this task may defer with.
    pub checkpoint_contract: Option<String>,
    /// The committed checkpoint this dispatch re-enters with: the one of the
    /// latest deferral. `None` on a dispatch before any deferral.
    pub checkpoint: Option<CheckpointRow>,
    /// The applied settings the attempt runs under: what its report keeps.
    pub generation: GenerationSettings,
    /// The run's context document (`run.context`), canonical JSON, or
    /// `None` for a run without one. The engine reads only its
    /// `partitions` field.
    pub context: Option<String>,
    /// The registered flow the run was submitted as (`run.flow`), or `None`
    /// for a run of a plan submitted directly. The worker hands it to the
    /// body with the run, task and epoch (`rflow.local.run_context()`).
    pub flow: Option<String>,
    /// Every asset input slice, pinned at the first admission and the same
    /// on every later one, in port (parameter) then key order. The worker
    /// reads a `bound` slice's value by `(commit, slot)`, as it does a
    /// bound predecessor's.
    pub asset_inputs: Vec<AssetInput>,
    /// Each partitioned output port's requested slices, by asset: what the
    /// body produces, fixed at submission and recomputed from the run's
    /// pins at the claim. Empty for a task without partitioned outputs.
    pub output_slices: Vec<OutputSlices>,
    /// The named limits the dispatch holds a slot of, ascending, each
    /// with how its body may pace itself by it ([`crate::limits`]). Empty
    /// in a deployment without limits and for a task no limit selects.
    pub limits: Vec<crate::limits::Held>,
    /// The source a capturing task polls, with the revision and cursor
    /// the claim read ([`crate::sources`]); `None` for any other task.
    pub source: Option<crate::sources::Grant>,
    /// What each consumer port receives ([`crate::consumers`]), ascending
    /// by parameter; its versions are also in `asset_inputs`, bound, in
    /// delivery order. Empty for a task without consumer ports.
    pub consumers: Vec<crate::consumers::Delivery>,
}

/// The requested slices of one partitioned output port of an admission.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutputSlices {
    pub asset: String,
    /// The keyed slot that holds the asset (`SLOT@KEY` per slice).
    pub slot: String,
    pub domain: String,
    /// A `reported` port: the body names its slices, and none is requested.
    pub reported: bool,
    /// The `required` output slices, in key order.
    pub slices: Vec<OutputSlice>,
}

/// One requested output slice and, for a time domain, its window.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutputSlice {
    pub key: String,
    pub window: Option<SliceWindow>,
}

/// One pinned input slice of an asset input port.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AssetInput {
    pub parameter: String,
    pub asset: String,
    /// `""` for the whole asset.
    pub key: String,
    /// The slice's window, for a time domain.
    pub window: Option<SliceWindow>,
    /// `bound` (a value), `empty` (accepted as intentionally empty:
    /// delivered as absent, not missing), `missing` (admitted under
    /// `missing: allow`) or `out_of_range` (outside the asset's extent).
    pub state: AssetInputState,
    pub commit: Option<String>,
    pub slot: Option<String>,
    /// The run whose record is pinned.
    pub source_run: Option<String>,
}

impl AssetInput {
    /// The admission's view of every row guard 8 read.
    pub fn of_context(assets: &AssetInputContext) -> Vec<Self> {
        assets
            .rows()
            .map(|row| Self {
                parameter: row.parameter.clone(),
                asset: row.asset.clone(),
                key: row.partition_key.clone(),
                window: assets
                    .windows
                    .get(&(row.asset.clone(), row.partition_key.clone()))
                    .copied(),
                state: row.state,
                commit: row.commit.clone(),
                slot: row.slot.clone(),
                source_run: row.source_run.clone(),
            })
            .collect()
    }
}

pub enum ClaimDecision {
    Admit(Box<Admission>, Vec<Mutation>),
    Settle(Vec<Mutation>),
    Wait(Wait),
    /// A gate wait (guard 9) of a `ready` invocation: the one wait that
    /// writes. Its `not_before_ms` moves `Limits::gate_recheck_ms` ahead,
    /// so the claim scan passes it until then.
    Park(Wait, Vec<Mutation>),
    Refuse(Refusal),
}

fn corrupt<T>(what: impl Into<String>) -> Result<T, StoreError> {
    Err(StoreError::Corrupt(what.into()))
}

/// Stable per `(incarnation, invocation, epoch)`, so admission needs no
/// randomness and a repeated decision names the same attempt.
pub fn attempt_id(incarnation: &str, id: &InvocationId, epoch: i64) -> String {
    let digest = blob_digest(
        format!(
            "rustflow/attempt/v2\0{incarnation}\0{}\0{}\0{}\0{epoch}",
            id.run, id.revision, id.task
        )
        .as_bytes(),
    );
    digest.trim_start_matches("sha256:")[..32].to_owned()
}

fn update(row: &InvocationRow, change: impl FnOnce(&mut InvocationUpdate)) -> Mutation {
    let mut set = InvocationUpdate::of(row);
    change(&mut set);
    Mutation::UpdateInvocation {
        id: row.id.clone(),
        expect_state: row.state,
        expect_epoch: row.epoch,
        set,
    }
}

fn update_attempt(row: &AttemptRow, change: impl FnOnce(&mut AttemptUpdate)) -> Mutation {
    let mut set = AttemptUpdate::of(row);
    change(&mut set);
    Mutation::UpdateAttempt {
        attempt: row.id.clone(),
        expect_state: row.state,
        set,
    }
}

fn event(
    id: &InvocationId,
    epoch: i64,
    kind: EventKind,
    commit: Option<&str>,
    at_ms: i64,
) -> Mutation {
    Mutation::InsertEvent(EventRow {
        run: id.run.clone(),
        task: id.task.clone(),
        epoch,
        kind,
        commit: commit.map(str::to_owned),
        at_ms,
    })
}

/// A task reached a terminal state outside a completion: its dependants are
/// evaluated by the next propagation step.
fn propagate(id: &InvocationId) -> Mutation {
    Mutation::PutPropagation(PropagationRow {
        run: id.run.clone(),
        task: id.task.clone(),
        after: None,
    })
}

/// Settle an undispatchable invocation without running user code.
fn settle(
    row: &InvocationRow,
    state: InvocationState,
    failure: Option<&str>,
    now_ms: i64,
) -> Vec<Mutation> {
    let kind = match state {
        InvocationState::Skipped => EventKind::Skipped,
        InvocationState::UpstreamFailed => EventKind::UpstreamFailed,
        InvocationState::Cancelled => EventKind::Cancelled,
        _ => EventKind::Failed,
    };
    vec![
        update(row, |set| {
            set.state = state;
            set.failure = failure.map(str::to_owned);
        }),
        event(&row.id, row.epoch, kind, None, now_ms),
        propagate(&row.id),
    ]
}

/// `generation` is the applied settings the attempt runs under
/// ([`crate::generation::applied`]); the attempt's record keeps them.
/// `gate_recheck_ms` is how far a gate wait parks a `ready` invocation.
pub fn decide_claim(
    ctx: &ClaimContext,
    lease_ms: u32,
    generation: &GenerationSettings,
    gate_recheck_ms: u32,
    limit_recheck_ms: u32,
) -> Result<ClaimDecision, StoreError> {
    let row = &ctx.invocation;
    // A stored gate that does not parse is corrupt, never a wait.
    let gated = crate::order::evaluate(ctx)?;
    let verdict = GUARDS
        .iter()
        .map(|(_, guard)| guard(ctx))
        .find(|verdict| *verdict != Verdict::Admit)
        .unwrap_or(Verdict::Admit);
    let decided = |kind, epoch| {
        gated
            .as_ref()
            .map(|(gate, node)| crate::order::decision(ctx, kind, epoch, gate, node))
    };
    Ok(match verdict {
        Verdict::Wait(wait @ (Wait::Gate { .. } | Wait::InputMissing { .. }))
            if row.state == InvocationState::Ready =>
        {
            let parked = update(row, |set| {
                set.not_before_ms = ctx.now_ms.saturating_add(i64::from(gate_recheck_ms));
            });
            ClaimDecision::Park(wait, vec![parked])
        }
        // A limit with no free slot parks its candidate with a waiter row;
        // the transaction that frees a slot wakes it. A deferral is never
        // moved: its `not_before_ms` is its checkpoint's.
        Verdict::Wait(wait @ Wait::Limit { .. })
            if matches!(
                row.state,
                InvocationState::Ready | InvocationState::RetryWait
            ) =>
        {
            let Wait::Limit { limit, .. } = &wait else {
                unreachable!("matched a limit wait")
            };
            let parked = update(row, |set| {
                set.not_before_ms = ctx.now_ms.saturating_add(i64::from(limit_recheck_ms));
            });
            let waiter = crate::limits::park(ctx, limit);
            ClaimDecision::Park(wait, vec![parked, waiter])
        }
        // A rate that does not admit yet parks its candidate at the time
        // it will, one interval later for each waiter ahead: nothing
        // polls, and the park spends nothing.
        Verdict::Wait(wait @ Wait::LimitRate { .. })
            if matches!(
                row.state,
                InvocationState::Ready | InvocationState::RetryWait
            ) =>
        {
            let Wait::LimitRate { limit, due_ms, .. } = &wait else {
                unreachable!("matched a rate wait")
            };
            let queued = crate::limits::queue(ctx, limit, *due_ms);
            ClaimDecision::Park(wait, vec![queued])
        }
        // A paused limit parks its candidate until the pause ends; a
        // resume wakes it. A pause with no end is looked at again as a
        // full limit is.
        Verdict::Wait(wait @ Wait::LimitPaused { .. })
            if matches!(
                row.state,
                InvocationState::Ready | InvocationState::RetryWait
            ) =>
        {
            let Wait::LimitPaused {
                limit, until_ms, ..
            } = &wait
            else {
                unreachable!("matched a pause wait")
            };
            let parked = update(row, |set| {
                set.not_before_ms = until_ms
                    .unwrap_or_else(|| ctx.now_ms.saturating_add(i64::from(limit_recheck_ms)));
            });
            let waiter = crate::limits::park(ctx, limit);
            ClaimDecision::Park(wait, vec![parked, waiter])
        }
        Verdict::Wait(wait) => ClaimDecision::Wait(wait),
        Verdict::Refuse(refusal) => ClaimDecision::Refuse(refusal),
        Verdict::Settle(settlement) => ClaimDecision::Settle(match settlement {
            Settlement::DeadlinePassed => {
                let mut mutations = settle(
                    row,
                    InvocationState::Failed,
                    Some(FAILURE_DEADLINE),
                    ctx.now_ms,
                );
                if row.state == InvocationState::Deferred {
                    // A waiting deferral kept its scopes for the re-entry
                    // that will now never run.
                    mutations.extend(protect::release_lost(row));
                }
                mutations
            }
            Settlement::Skipped => settle(row, InvocationState::Skipped, None, ctx.now_ms),
            Settlement::UpstreamFailed => {
                settle(row, InvocationState::UpstreamFailed, None, ctx.now_ms)
            }
            Settlement::InputMissing => settle(
                row,
                InvocationState::Failed,
                Some(FAILURE_INPUT_MISSING),
                ctx.now_ms,
            ),
            Settlement::NothingPending => settle(
                row,
                InvocationState::Skipped,
                Some(crate::consumers::FAILURE_NOTHING_PENDING),
                ctx.now_ms,
            ),
            Settlement::GateSkipped | Settlement::GateFailed => {
                let (state, failure, kind) = if settlement == Settlement::GateSkipped {
                    (
                        InvocationState::Skipped,
                        crate::order::FAILURE_GATE_UNSATISFIED,
                        OrderDecisionKind::Skipped,
                    )
                } else {
                    (
                        InvocationState::UpstreamFailed,
                        crate::order::FAILURE_GATE_FAILED,
                        OrderDecisionKind::Failed,
                    )
                };
                let mut mutations = settle(row, state, Some(failure), ctx.now_ms);
                mutations.extend(decided(kind, row.epoch));
                if row.state == InvocationState::Deferred {
                    // A waiting deferral kept its scopes for a re-entry
                    // that will now never run.
                    mutations.extend(protect::release_lost(row));
                }
                mutations
            }
        }),
        Verdict::Admit => {
            let Some(epoch) = row.epoch.checked_add(1) else {
                return corrupt("epoch overflow");
            };
            // Missing or damaged evidence never falls back to a cold start.
            match &ctx.checkpoint {
                None if row.state == InvocationState::Deferred => {
                    return corrupt("deferred invocation without its checkpoint");
                }
                Some(checkpoint)
                    if checkpoint.representation == Representation::Inline
                        && (checkpoint.bytes.len() as i64 != checkpoint.size
                            || blob_digest(&checkpoint.bytes) != checkpoint.digest) =>
                {
                    return corrupt("stored checkpoint does not match its digest");
                }
                _ => {}
            }
            let fence = Fence {
                deployment: Deployment {
                    namespace: ctx.deployment.namespace.clone(),
                    incarnation: ctx.deployment.incarnation.clone(),
                },
                invocation: row.id.clone(),
                worker_incarnation: ctx
                    .worker
                    .as_ref()
                    .map(|w| w.incarnation.clone())
                    .unwrap_or_default(),
                attempt: attempt_id(&ctx.deployment.incarnation, &row.id, epoch),
                epoch,
            };
            // An absolute deadline is never extended by a lease.
            let lease_until_ms = cap(ctx.now_ms + i64::from(lease_ms), row.deadline_at_ms);
            let mut inputs = Vec::with_capacity(ctx.predecessors.len());
            for predecessor in &ctx.predecessors {
                let evidence = match (&predecessor.acceptance, predecessor.state) {
                    (Some(accepted), InvocationState::Succeeded)
                        if accepted.status == OutcomeStatus::Succeeded =>
                    {
                        Some(PredecessorEvidence {
                            task: predecessor.edge.predecessor.clone(),
                            commit: accepted.commit.clone(),
                            outcome: accepted.outcome.clone(),
                        })
                    }
                    (_, InvocationState::Succeeded) => {
                        return corrupt("succeeded predecessor without an accepted success");
                    }
                    _ => None,
                };
                inputs.push(Input {
                    edge: predecessor.edge.clone(),
                    state: predecessor.state,
                    evidence,
                });
            }
            let Ok(outputs) = serde_json::from_str::<Vec<SlotContract>>(&row.output_slots) else {
                return corrupt("stored output slots do not parse");
            };
            let mut mutations = vec![
                update(row, |set| {
                    set.state = InvocationState::Running;
                    set.epoch = epoch;
                }),
                Mutation::InsertAttempt(AttemptRow {
                    id: fence.attempt.clone(),
                    invocation: row.id.clone(),
                    epoch,
                    worker_incarnation: fence.worker_incarnation.clone(),
                    deployment_incarnation: ctx.deployment.incarnation.clone(),
                    state: AttemptState::Running,
                    lease_until_ms,
                    started_at_ms: ctx.now_ms,
                    ended_at_ms: None,
                    commit: None,
                    status: None,
                    outcome: None,
                    failure_class: None,
                    report: Vec::new(),
                    placement: match &ctx.worker {
                        Some(worker) => eligibility::admission_record(
                            worker,
                            &ctx.placement,
                            owned_domain(ctx).ok().flatten(),
                            generation,
                            &crate::limits::admitted(ctx),
                        ),
                        None => return corrupt("admission without a worker"),
                    },
                }),
            ];
            mutations.extend(protect::admit(ctx, epoch)?);
            mutations.extend(crate::limits::admit(ctx, epoch));
            mutations.extend(decided(OrderDecisionKind::Admitted, epoch));
            // A first admission pins its asset inputs; every later one reads
            // them back. A bound slice names an output that exists.
            let assets = &ctx.asset_inputs;
            for bound in assets.rows().filter(|r| r.state == AssetInputState::Bound) {
                match (&bound.commit, &bound.slot) {
                    (Some(commit), Some(slot)) if ctx.inputs.output(commit, slot).is_some() => {}
                    _ => return corrupt("a bound asset input without its output"),
                }
            }
            let (consumed, deliveries, writes) = crate::consumers::admit(ctx, epoch);
            mutations.extend(writes);
            if !assets.pinned {
                mutations.extend(assets.rows().map(|row| {
                    Mutation::Partitions(PartitionMutation::InsertAssetInput(AssetInputRow {
                        epoch,
                        resolved_at_ms: ctx.now_ms,
                        ..row.clone()
                    }))
                }));
            }
            let admission = Admission {
                fence,
                invocation: Invocation {
                    id: row.id.clone(),
                    definition: row.definition.clone(),
                    inputs: row.inputs.clone(),
                    output_contract: row.output_contract.clone(),
                    loss_policy: row.loss_policy,
                },
                lease_until_ms,
                deadline_at_ms: row.deadline_at_ms,
                attempt_timeout_ms: row.attempt_timeout_ms,
                retries_used: row.retries_used,
                inputs,
                outputs,
                checkpoint_contract: row.checkpoint.clone(),
                checkpoint: ctx.checkpoint.clone(),
                generation: generation.clone(),
                context: ctx.run.context.clone(),
                flow: ctx.run.flow.clone(),
                asset_inputs: AssetInput::of_context(&ctx.asset_inputs)
                    .into_iter()
                    .chain(consumed)
                    .collect(),
                // Filled by the claim from the run's pins.
                output_slices: Vec::new(),
                limits: crate::limits::held(ctx),
                // Filled by the claim under the source's scope anchor.
                source: None,
                consumers: deliveries,
            };
            ClaimDecision::Admit(Box::new(admission), mutations)
        }
    })
}

/// `failure` of an invocation that failed because its absolute deadline
/// passed, and the class a worker reports for a body it stopped at the
/// deadline. That class is never retried.
pub const FAILURE_DEADLINE: &str = "deadline";

fn cap(lease_until_ms: i64, deadline_at_ms: Option<i64>) -> i64 {
    deadline_at_ms.map_or(lease_until_ms, |deadline| lease_until_ms.min(deadline))
}

/// Invariant 1: only the current fence, with a live lease, renews or completes.
fn live<'a>(
    ctx: &'a CompletionContext,
    pinned: &Deployment,
    fence: &Fence,
) -> Result<(&'a InvocationRow, &'a AttemptRow), Rejection> {
    match current(ctx, pinned, fence)? {
        (row, attempt) if attempt.lease_until_ms > ctx.now_ms => Ok((row, attempt)),
        _ => Err(Rejection::Stale),
    }
}

/// The running attempt of `fence` that no recovery has settled yet, whether
/// or not its lease is still live.
fn current<'a>(
    ctx: &'a CompletionContext,
    pinned: &Deployment,
    fence: &Fence,
) -> Result<(&'a InvocationRow, &'a AttemptRow), Rejection> {
    match (&ctx.invocation, &ctx.attempt) {
        (Some(row), Some(attempt))
            if &fence.deployment == pinned
                && attempt.invocation == fence.invocation
                && attempt.epoch == fence.epoch
                && attempt.worker_incarnation == fence.worker_incarnation
                && attempt.deployment_incarnation == pinned.incarnation
                && attempt.state == AttemptState::Running
                && row.state == InvocationState::Running
                && row.epoch == fence.epoch =>
        {
            Ok((row, attempt))
        }
        _ => Err(Rejection::Stale),
    }
}

/// Invariant 1 for a completion. The absolute deadline caps every lease, so
/// a fenced worker that stopped its body at the cutoff reports a lease that
/// the cutoff itself ended. That one report, a `deadline` failure of the
/// current fence whose lease ended exactly at the invocation's deadline, is
/// still accepted until recovery settles the attempt: the outcome of a body
/// its own worker stopped at the cutoff never depends on how quickly the
/// report reached the store. Nothing else is accepted after the lease, and
/// recovery of an unreported attempt still holds it.
fn live_for_completion<'a>(
    ctx: &'a CompletionContext,
    pinned: &Deployment,
    envelope: &Envelope,
) -> Result<(&'a InvocationRow, &'a AttemptRow), Rejection> {
    let stopped_at_deadline = matches!(
        &envelope.status,
        Status::Failed { class, .. } if class == FAILURE_DEADLINE
    ) && envelope.outputs.is_empty();
    match live(ctx, pinned, &envelope.fence) {
        Err(Rejection::Stale) if stopped_at_deadline => {
            match current(ctx, pinned, &envelope.fence)? {
                (row, attempt)
                    if row.deadline_at_ms == Some(attempt.lease_until_ms)
                        && attempt.lease_until_ms <= ctx.now_ms =>
                {
                    Ok((row, attempt))
                }
                _ => Err(Rejection::Stale),
            }
        }
        decided => decided,
    }
}

pub fn decide_renew(
    ctx: &CompletionContext,
    pinned: &Deployment,
    fence: &Fence,
    lease_ms: u32,
) -> Result<(i64, Vec<Mutation>), Rejection> {
    let (row, attempt) = live(ctx, pinned, fence)?;
    let extended = attempt.lease_until_ms.max(ctx.now_ms + i64::from(lease_ms));
    let lease_until_ms = cap(extended, row.deadline_at_ms);
    let renew = update_attempt(attempt, |set| set.lease_until_ms = lease_until_ms);
    Ok((lease_until_ms, vec![renew]))
}

pub fn receipt(attempt: &AttemptRow, namespace: &str) -> Result<Receipt, StoreError> {
    match (&attempt.commit, attempt.status, &attempt.outcome) {
        (Some(commit), Some(status), Some(outcome)) => Ok(Receipt {
            completion: Completion {
                fence: attempt.fence(namespace),
                commit: commit.clone(),
                status,
                outcome: outcome.clone(),
            },
        }),
        _ => corrupt("ended attempt without a complete outcome"),
    }
}

/// What an accepted completion makes of its invocation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Next {
    Succeeded,
    /// A classified failure with retry budget left: eligible again at this time.
    RetryWait {
        not_before_ms: i64,
    },
    /// A `throttled` failure of a dispatch that held a limit, with
    /// `on-throttle` waits left: eligible again at this time. It is a
    /// `retry_wait` that uses no retry budget.
    ThrottleWait {
        not_before_ms: i64,
    },
    Failed,
    /// A once-only body that may have started and did not succeed: its
    /// effects are unknown, so no retry policy may repeat it.
    Held,
}

/// The one function that decides the state after a completion.
/// `throttle` is what the engine read for a `throttled` failure of a
/// dispatch that held limits ([`crate::limits::Throttle`]).
pub fn next_state(
    status: &Status,
    row: &InvocationRow,
    attempt: &str,
    now_ms: i64,
    throttle: Option<&crate::limits::Throttle>,
) -> Result<Next, StoreError> {
    let Status::Failed {
        class,
        body_started,
        retry_after_ms,
    } = status
    else {
        return Ok(Next::Succeeded);
    };
    // The earliest the task asked to run again, when it asked.
    let floor =
        retry_after_ms.map(|ms| now_ms.saturating_add(i64::try_from(ms).unwrap_or(i64::MAX)));
    // A wait that could only end at or after the deadline never runs.
    let in_time = |at: i64| row.deadline_at_ms.is_none_or(|deadline| at < deadline);
    if row.once && *body_started != BodyStarted::No {
        return Ok(Next::Held);
    }
    // The worker stopped the body because the absolute deadline arrived:
    // nothing could run after it, so the little time left is not retried in.
    if class == FAILURE_DEADLINE {
        return Ok(Next::Failed);
    }
    // The limits the dispatch held are its retry configuration for a
    // throttle: each `on-throttle` policy must admit one more wait, and the
    // wait is the longest of theirs and of what the task asked for.
    if let Some(throttle) = throttle {
        let ordinal = u32::try_from(throttle.used + 1).unwrap_or(u32::MAX);
        let mut at = floor.unwrap_or(now_ms);
        for (_, policy) in &throttle.policies {
            match policy.not_before_ms(now_ms, ordinal, class, attempt) {
                Some(wake) => at = at.max(wake),
                None => return Ok(Next::Failed),
            }
        }
        return Ok(if in_time(at) {
            Next::ThrottleWait { not_before_ms: at }
        } else {
            Next::Failed
        });
    }
    let Some(policy) = &row.retry else {
        return Ok(Next::Failed);
    };
    let Ok(policy) = serde_json::from_str::<RetryPolicy>(policy) else {
        return corrupt("stored retry policy does not parse");
    };
    let ordinal = u32::try_from(row.retries_used + 1).unwrap_or(u32::MAX);
    Ok(
        match policy
            .not_before_ms(now_ms, ordinal, class, attempt)
            .map(|at| at.max(floor.unwrap_or(at)))
        {
            Some(at) if in_time(at) => Next::RetryWait { not_before_ms: at },
            _ => Next::Failed,
        },
    )
}

/// Evaluate waiting dependants from their stored counts. Each loaded edge
/// whose predecessor's outcome differs from what the counts count for it
/// (`seen`) moves the counts by that one edge, written with
/// [`Mutation::CountPredecessors`] before any settlement of the dependant.
/// `settled` overlays the state a task reaches in this same transaction
/// over the loaded predecessor states. The work is one step per loaded
/// edge, so a dependant loaded once per predecessor costs its number of
/// predecessors over the whole run, not their square.
pub fn advance_dependents(
    dependents: &[Dependent],
    settled: Option<(&str, InvocationState)>,
    now_ms: i64,
) -> Vec<Mutation> {
    let mut mutations = Vec::new();
    for dependent in dependents {
        let row = &dependent.invocation;
        if row.state != InvocationState::Waiting {
            continue;
        }
        let mut counts = dependent.counts;
        let mut seen = Vec::new();
        for edge in &dependent.edges {
            let state = match settled {
                Some((task, state)) if task == edge.predecessor => state,
                _ => edge.state,
            };
            let outcome = PredecessorOutcome::of(state);
            if outcome != edge.seen {
                counts.remove(edge.kind, edge.seen);
                counts.add(edge.kind, outcome);
                seen.push((edge.predecessor.clone(), outcome));
            }
        }
        if !seen.is_empty() {
            mutations.push(Mutation::CountPredecessors {
                run: row.id.run.clone(),
                task: row.id.task.clone(),
                expect: dependent.counts,
                counts,
                seen,
            });
        }
        match counted_readiness(row.trigger_rule, &counts) {
            Readiness::Pending => {}
            Readiness::Ready => mutations.push(update(row, |set| {
                set.state = InvocationState::Ready;
                set.not_before_ms = now_ms;
            })),
            Readiness::Skip => {
                mutations.extend(settle(row, InvocationState::Skipped, None, now_ms))
            }
            Readiness::UpstreamFailed => {
                mutations.extend(settle(row, InvocationState::UpstreamFailed, None, now_ms));
            }
        }
    }
    mutations
}

pub enum CompleteDecision {
    /// The commit was already accepted with identical content. Nothing is written.
    Replay(Receipt),
    Accept(Receipt, Vec<Mutation>),
}

/// `recording` is what the engine prepared for an invocation with
/// partitions ([`crate::partition::completion::prepare`]); `throttle` is
/// what it read for a `throttled` failure of a dispatch that held limits
/// ([`crate::limits::throttle`]).
pub fn decide_complete(
    ctx: &CompletionContext,
    pinned: &Deployment,
    envelope: &Envelope,
    recording: Option<&crate::partition::completion::Recording>,
    throttle: Option<&crate::limits::Throttle>,
) -> Result<CompleteDecision, crate::Error> {
    let completion = envelope.completion();
    if let Some(prior) = &ctx.prior {
        if prior.state == AttemptState::Deferred {
            // The commit id is a deferral's replay key.
            return Err(Rejection::Conflict.into());
        }
        let stored = receipt(prior, &pinned.namespace)?;
        return if stored.completion == completion {
            Ok(CompleteDecision::Replay(stored))
        } else {
            Err(Rejection::Conflict.into())
        };
    }
    let (row, attempt) = live_for_completion(ctx, pinned, envelope)?;
    let Ok(declared) = serde_json::from_str::<Vec<SlotContract>>(&row.output_slots) else {
        return Err(StoreError::Corrupt("stored output slots do not parse".into()).into());
    };
    if !envelope.satisfies(&declared) {
        return Err(Rejection::Conflict.into());
    }
    let Some(assets) = crate::assets::TaskAssets::parse(&row.assets) else {
        return Err(StoreError::Corrupt("stored asset declarations do not parse".into()).into());
    };
    // A producer's success carries its expansion; nothing else carries one.
    if !crate::expansion::matches(assets.expands.as_deref(), envelope) {
        return Err(Rejection::Conflict.into());
    }
    let now_ms = ctx.now_ms;
    let next = next_state(&envelope.status, row, &attempt.id, now_ms, throttle)?;
    let class = envelope.failure_class().map(str::to_owned);
    // What the settings recorded at the claim let the store keep.
    let settings = GenerationSettings::of_record(&attempt.placement);
    let report = settings.stored_report(&envelope.report);
    let mut mutations = vec![update_attempt(attempt, |set| {
        set.state = match completion.status {
            OutcomeStatus::Succeeded => AttemptState::Succeeded,
            OutcomeStatus::Failed => AttemptState::Failed,
        };
        set.ended_at_ms = Some(now_ms);
        set.commit = Some(completion.commit.clone());
        set.status = Some(completion.status);
        set.outcome = Some(completion.outcome.clone());
        set.failure_class = class.clone();
        set.report = report;
    })];
    let accept = || {
        Mutation::InsertAcceptance(AcceptanceRow {
            commit: completion.commit.clone(),
            invocation: row.id.clone(),
            epoch: row.epoch,
            attempt: attempt.id.clone(),
            status: completion.status,
            outcome: completion.outcome.clone(),
            accepted_at_ms: now_ms,
        })
    };
    let commit = Some(completion.commit.as_str());
    let settled = match next {
        Next::Succeeded => {
            mutations.push(update(row, |set| set.state = InvocationState::Succeeded));
            let Mutation::InsertAcceptance(acceptance) = accept() else {
                unreachable!("accept inserts an acceptance")
            };
            let Some(recorded) = crate::assets::records(&assets, &acceptance, envelope, recording)
            else {
                return Err(Rejection::Conflict.into());
            };
            let observed = if settings.observed_schema {
                crate::observed::records(&acceptance, &envelope.outputs)
            } else {
                Vec::new()
            };
            mutations.push(Mutation::InsertAcceptance(acceptance));
            mutations.extend(
                envelope
                    .outputs
                    .iter()
                    .map(|output| Mutation::InsertOutput(output.row(&completion.commit))),
            );
            mutations.extend(recorded);
            mutations.extend(observed);
            mutations.push(event(
                &row.id,
                row.epoch,
                EventKind::Succeeded,
                commit,
                now_ms,
            ));
            Some(InvocationState::Succeeded)
        }
        Next::RetryWait { not_before_ms } => {
            mutations.push(update(row, |set| {
                set.state = InvocationState::RetryWait;
                set.retries_used += 1;
                set.not_before_ms = not_before_ms;
                set.failure = class.clone();
            }));
            mutations.push(event(
                &row.id,
                row.epoch,
                EventKind::RetryScheduled,
                commit,
                now_ms,
            ));
            None
        }
        Next::ThrottleWait { not_before_ms } => {
            // `retries_used` is not touched: the wait is counted by its
            // own row, which also keeps the wake for a replay.
            mutations.push(update(row, |set| {
                set.state = InvocationState::RetryWait;
                set.not_before_ms = not_before_ms;
                set.failure = class.clone();
            }));
            mutations.push(crate::limits::throttle_wait(
                row,
                &completion.commit,
                envelope.status.retry_after_ms(),
                not_before_ms,
                now_ms,
            ));
            mutations.push(event(
                &row.id,
                row.epoch,
                EventKind::RetryScheduled,
                commit,
                now_ms,
            ));
            None
        }
        Next::Failed => {
            mutations.push(update(row, |set| {
                set.state = InvocationState::Failed;
                set.failure = class.clone();
            }));
            mutations.push(accept());
            mutations.push(event(&row.id, row.epoch, EventKind::Failed, commit, now_ms));
            Some(InvocationState::Failed)
        }
        Next::Held => {
            mutations.push(update(row, |set| {
                set.state = InvocationState::Held;
                set.failure = class.clone();
            }));
            mutations.extend(protect::open_hold(
                row,
                HoldReason::AcceptedFailure,
                commit,
                now_ms,
            ));
            mutations.push(event(&row.id, row.epoch, EventKind::Held, commit, now_ms));
            None
        }
    };
    if next != Next::Held {
        mutations.extend(protect::settle_outcome(
            row,
            attempt.started_at_ms,
            &envelope.status,
        )?);
        // Success, final failure and a retry wait give the slots back.
        mutations.extend(crate::limits::release(&row.id, attempt, now_ms));
        // The units the body spent itself move each limit's time.
        mutations.extend(crate::limits::paced(
            &row.id,
            attempt,
            &envelope.paced,
            now_ms,
        ));
    } else {
        mutations.extend(crate::limits::retain(&row.id, attempt));
    }
    // A throttled holder pauses its limits for everyone: until its own
    // wake, or, when it does not run again, for as long as it asked.
    if let Some(throttle) = throttle {
        let until_ms = match next {
            Next::ThrottleWait { not_before_ms } => Some(not_before_ms),
            _ => envelope
                .status
                .retry_after_ms()
                .map(|ms| now_ms.saturating_add(i64::try_from(ms).unwrap_or(i64::MAX))),
        };
        if let Some(until_ms) = until_ms.filter(|until| *until > now_ms) {
            mutations.extend(crate::limits::throttled(
                throttle, &row.id, until_ms, now_ms,
            ));
        }
    }
    if let Some(state) = settled {
        match &ctx.dependents {
            Dependents::Loaded(dependents) => mutations.extend(advance_dependents(
                dependents,
                Some((row.id.task.as_str(), state)),
                now_ms,
            )),
            Dependents::Deferred => mutations.push(propagate(&row.id)),
        }
    }
    Ok(CompleteDecision::Accept(Receipt { completion }, mutations))
}

pub enum DeferDecision {
    /// The deferral was already accepted with identical content. Nothing is written.
    Replay(Deferred),
    Accept(Deferred, Vec<Mutation>),
}

/// A fenced worker ends its dispatch cooperatively. The attempt ends as
/// `deferred` with the commit id, the checkpoint is stored once and the
/// invocation waits in `deferred` until the wake time, where a claim
/// re-enters it. Nothing is accepted, no retry budget is used and no
/// dependant moves. `committed` is the checkpoint row of the attempt the
/// commit id already ended, when there is one.
pub fn decide_defer(
    ctx: &CompletionContext,
    pinned: &Deployment,
    deferral: &Deferral,
    committed: Option<&CheckpointRow>,
) -> Result<DeferDecision, crate::Error> {
    if let Some(prior) = &ctx.prior {
        // Replay is by commit id and whole content, under the same fence.
        if prior.state != AttemptState::Deferred
            || prior.fence(&pinned.namespace) != deferral.fence
            || prior.outcome.as_deref() != Some(deferral.digest().as_str())
        {
            return Err(Rejection::Conflict.into());
        }
        let Some(committed) = committed.filter(|row| row.commit == deferral.commit) else {
            return Err(
                StoreError::Corrupt("deferred attempt without its checkpoint".into()).into(),
            );
        };
        return Ok(DeferDecision::Replay(Deferred {
            writer: deferral.fence.clone(),
            commit: deferral.commit.clone(),
            wake_at_ms: committed.wake_at_ms,
        }));
    }
    let (row, attempt) = live(ctx, pinned, &deferral.fence)?;
    // The contract check: only a task that declared a checkpoint defers,
    // and only with a checkpoint of the declared codec contract.
    if row.checkpoint.as_deref() != Some(deferral.codec_contract.as_str()) {
        return Err(Rejection::Conflict.into());
    }
    let now_ms = ctx.now_ms;
    let checkpoint = deferral.row(now_ms);
    // The absolute deadline bounds every segment: a wake at or after it
    // could never be claimed, so it is refused and the dispatch stays live.
    if row
        .deadline_at_ms
        .is_some_and(|deadline| checkpoint.wake_at_ms >= deadline)
    {
        return Err(Rejection::Conflict.into());
    }
    let deferred = Deferred {
        writer: deferral.fence.clone(),
        commit: deferral.commit.clone(),
        wake_at_ms: checkpoint.wake_at_ms,
    };
    let report = GenerationSettings::of_record(&attempt.placement).stored_report(&deferral.report);
    let mut mutations = vec![
        update_attempt(attempt, |set| {
            set.state = AttemptState::Deferred;
            set.ended_at_ms = Some(now_ms);
            set.commit = Some(deferral.commit.clone());
            set.outcome = Some(deferral.digest());
            set.report = report;
        }),
        update(row, |set| {
            set.state = InvocationState::Deferred;
            set.not_before_ms = checkpoint.wake_at_ms;
        }),
        Mutation::InsertCheckpoint(checkpoint),
        event(
            &row.id,
            row.epoch,
            EventKind::Deferred,
            Some(&deferral.commit),
            now_ms,
        ),
    ];
    // The slots are kept for the re-entry; the units the body spent itself
    // move each limit's time now.
    mutations.extend(crate::limits::paced(
        &row.id,
        attempt,
        &deferral.paced,
        now_ms,
    ));
    Ok(DeferDecision::Accept(deferred, mutations))
}

/// `failure_class` of an attempt its worker returned before the body
/// started because it could not read a committed input.
pub const FAILURE_INPUT_UNAVAILABLE: &str = "input_unavailable";

/// What a worker found for one data edge of its attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InputReport {
    /// The predecessor task of the data edge.
    pub predecessor: String,
    pub fault: InputFault,
}

pub enum ReturnDecision {
    /// This fence already returned the attempt. Nothing is written.
    Replay,
    Record(Vec<Mutation>),
}

/// A worker hands back an admitted attempt whose body did not start because
/// committed input bytes were missing or corrupt. The condition is recorded
/// against each output, the attempt ends, and the invocation is ready again
/// behind guard 8. No retry budget is used and no outcome is accepted: the
/// producer's acceptance and the output rows are untouched.
pub fn decide_return(
    claim: &ClaimContext,
    ctx: &CompletionContext,
    pinned: &Deployment,
    fence: &Fence,
    reports: &[InputReport],
) -> Result<ReturnDecision, Rejection> {
    if let Some(attempt) = &ctx.attempt
        && attempt.fence(&pinned.namespace) == *fence
        && attempt.state == AttemptState::Failed
        && attempt.commit.is_none()
        && attempt.failure_class.as_deref() == Some(FAILURE_INPUT_UNAVAILABLE)
    {
        return Ok(ReturnDecision::Replay);
    }
    let (row, attempt) = live(ctx, pinned, fence)?;
    if reports.is_empty() || claim.invocation.id != row.id {
        return Err(Rejection::Invalid);
    }
    let now_ms = ctx.now_ms;
    let mut mutations = Vec::new();
    for (position, report) in reports.iter().enumerate() {
        let duplicate = reports[..position]
            .iter()
            .any(|earlier| earlier.predecessor == report.predecessor);
        let predecessor = claim
            .predecessors
            .iter()
            .find(|known| known.edge.predecessor == report.predecessor);
        // Only bytes in an artifact store can be unavailable: an inline
        // value is in its row.
        let output = predecessor
            .and_then(|predecessor| bound_output(&claim.inputs, predecessor))
            .filter(|output| output.representation == Representation::External && !duplicate);
        let Some(output) = output else {
            return Err(Rejection::Conflict);
        };
        let known = claim
            .inputs
            .unavailable
            .iter()
            .find(|known| known.commit == output.commit && known.slot == output.slot);
        let reports = known.map_or(0, |known| known.reports);
        // An expired value stays expired: a read of its object, which the
        // orphan sweep may have removed, does not change why it is gone.
        let expired = known
            .filter(|known| known.state == InputFaultState::Open)
            .and_then(|known| known.policy_generation);
        if report.fault == InputFault::Expired && expired.is_none() {
            return Err(Rejection::Invalid);
        }
        mutations.push(Mutation::PutInputUnavailable(InputUnavailableRow {
            commit: output.commit.clone(),
            slot: output.slot.clone(),
            state: InputFaultState::Open,
            fault: if expired.is_some() {
                InputFault::Expired
            } else {
                report.fault
            },
            policy_generation: expired,
            run: row.id.run.clone(),
            task: row.id.task.clone(),
            epoch: row.epoch,
            reported_at_ms: now_ms,
            reports: reports + 1,
            cleared_at_ms: None,
        }));
    }
    mutations.push(update_attempt(attempt, |set| {
        set.state = AttemptState::Failed;
        set.ended_at_ms = Some(now_ms);
        set.failure_class = Some(FAILURE_INPUT_UNAVAILABLE.to_owned());
    }));
    mutations.push(update(row, |set| {
        set.state = InvocationState::Ready;
        set.not_before_ms = now_ms;
    }));
    mutations.push(event(
        &row.id,
        row.epoch,
        EventKind::InputUnavailable,
        None,
        now_ms,
    ));
    // The fenced worker itself establishes that the body never started.
    let unstarted = Status::failed(FAILURE_INPUT_UNAVAILABLE, BodyStarted::No);
    mutations.extend(
        protect::settle_outcome(row, attempt.started_at_ms, &unstarted)
            .map_err(|_| Rejection::Conflict)?,
    );
    mutations.extend(crate::limits::release(&row.id, attempt, now_ms));
    Ok(ReturnDecision::Record(mutations))
}

/// `failure_class` of an attempt its worker released because the attempt's
/// lease ended before the worker could start its body.
pub const FAILURE_NEVER_STARTED: &str = "never_started";

/// A worker releases an admitted attempt whose body it never started: the
/// attempt's lease ended first (its claim's commit, or the preparation,
/// took longer than the lease). Accepted while the attempt is still the
/// invocation's current, unsettled one under `fence`, lease ended or not:
/// no recovery, hold or later fence has taken it, so no other body can
/// have started for it. The attempt ends `never_started` and the
/// invocation is ready again, with its checkpoint if it has one (cancelled
/// when cancellation was requested); no retry budget and no loss policy is
/// involved. After a recovery settled the attempt the fence is stale, as for
/// any late write.
pub fn decide_release_unstarted(
    ctx: &CompletionContext,
    pinned: &Deployment,
    fence: &Fence,
) -> Result<ReturnDecision, Rejection> {
    if let Some(attempt) = &ctx.attempt
        && attempt.fence(&pinned.namespace) == *fence
        && attempt.state == AttemptState::Failed
        && attempt.commit.is_none()
        && attempt.failure_class.as_deref() == Some(FAILURE_NEVER_STARTED)
    {
        return Ok(ReturnDecision::Replay);
    }
    let (row, attempt) = current(ctx, pinned, fence)?;
    let now_ms = ctx.now_ms;
    let cancelled = row.cancel_requested
        || ctx
            .run
            .as_ref()
            .is_some_and(|run| run.cancel_requested_at_ms.is_some());
    let mut mutations = vec![update_attempt(attempt, |set| {
        set.state = AttemptState::Failed;
        set.ended_at_ms = Some(now_ms);
        set.failure_class = Some(FAILURE_NEVER_STARTED.to_owned());
    })];
    if cancelled {
        // Nothing of it ran: a requested cancellation takes effect at once.
        let mut settled = settle(row, InvocationState::Cancelled, None, now_ms);
        if let Some(Mutation::UpdateInvocation { set, .. }) = settled.first_mut() {
            set.cancel_requested = true;
        }
        mutations.extend(settled);
    } else {
        mutations.extend([
            update(row, |set| {
                set.state = InvocationState::Ready;
                set.not_before_ms = now_ms;
            }),
            event(&row.id, row.epoch, EventKind::Recovered, None, now_ms),
        ]);
    }
    let unstarted = Status::failed(FAILURE_NEVER_STARTED, BodyStarted::No);
    mutations.extend(
        protect::settle_outcome(row, attempt.started_at_ms, &unstarted)
            .map_err(|_| Rejection::Conflict)?,
    );
    mutations.extend(crate::limits::release(&row.id, attempt, now_ms));
    Ok(ReturnDecision::Record(mutations))
}

/// Lease expiry never proves that work stopped: the loss policy decides.
/// `checkpointed` says whether the invocation has a committed checkpoint.
pub fn decide_recover(
    ctx: &SettleContext,
    checkpointed: bool,
) -> Result<(Recovery, Vec<Mutation>), StoreError> {
    recover(ctx, false, checkpointed)
}

/// Recovery of a running attempt admitted under an earlier deployment
/// incarnation, decided while a restored copy is activated: its lease is
/// over whatever it says, because its fence can never be presented again.
/// The loss policy decides as for any lost lease.
pub fn decide_restore_recover(
    ctx: &SettleContext,
    checkpointed: bool,
) -> Result<(Recovery, Vec<Mutation>), StoreError> {
    recover(ctx, true, checkpointed)
}

fn recover(
    ctx: &SettleContext,
    fenced: bool,
    checkpointed: bool,
) -> Result<(Recovery, Vec<Mutation>), StoreError> {
    let Some(row) = &ctx.invocation else {
        return Ok((Recovery::NotExpired, Vec::new()));
    };
    match (row.state, &ctx.attempt) {
        (InvocationState::Held, _) => Ok((Recovery::Held, Vec::new())),
        (InvocationState::Running, Some(attempt)) if attempt.state == AttemptState::Running => {
            if attempt.lease_until_ms > ctx.now_ms && !fenced {
                return Ok((Recovery::NotExpired, Vec::new()));
            }
            let cancelled = row.cancel_requested
                || ctx
                    .run
                    .as_ref()
                    .is_some_and(|run| run.cancel_requested_at_ms.is_some());
            let now_ms = ctx.now_ms;
            // On a task that declared a checkpoint, `retry_safe` permits
            // re-entry with the committed checkpoint and nothing else: a
            // segment lost before any checkpoint was committed has nothing
            // to re-enter and is never started cold.
            let repeatable = row.loss_policy == LossPolicy::RetrySafe
                && (row.checkpoint.is_none() || checkpointed);
            Ok(if repeatable && !cancelled {
                let mut mutations = vec![
                    update(row, |set| {
                        set.state = InvocationState::Ready;
                        set.not_before_ms = now_ms;
                    }),
                    update_attempt(attempt, |set| {
                        set.state = AttemptState::Expired;
                        set.ended_at_ms = Some(now_ms);
                    }),
                    event(&row.id, row.epoch, EventKind::Recovered, None, now_ms),
                ];
                mutations.extend(protect::release_lost(row));
                mutations.extend(crate::limits::release(&row.id, attempt, now_ms));
                // Nothing says how many units the lost body spent itself.
                mutations.extend(crate::limits::unknown(&row.id, attempt, now_ms));
                (Recovery::Ready, mutations)
            } else {
                let reason = if cancelled {
                    HoldReason::CancelledAfterAdmission
                } else {
                    HoldReason::PriorDispatchUnresolved
                };
                (
                    Recovery::Held,
                    hold(row, Some(attempt), cancelled, reason, now_ms),
                )
            })
        }
        (InvocationState::Running, _) => corrupt("running invocation without a running attempt"),
        _ => Ok((Recovery::NotExpired, Vec::new())),
    }
}

fn hold(
    row: &InvocationRow,
    running: Option<&AttemptRow>,
    cancel: bool,
    reason: HoldReason,
    now_ms: i64,
) -> Vec<Mutation> {
    let mut mutations = vec![update(row, |set| {
        set.state = InvocationState::Held;
        set.cancel_requested |= cancel;
    })];
    mutations.extend(running.map(|attempt| {
        update_attempt(attempt, |set| {
            set.state = AttemptState::Held;
            set.ended_at_ms = Some(now_ms);
        })
    }));
    mutations.extend(protect::open_hold(row, reason, None, now_ms));
    // A dispatch that may still be executing keeps its limit slots.
    mutations
        .extend(running.map_or_else(Vec::new, |attempt| crate::limits::retain(&row.id, attempt)));
    mutations.push(event(&row.id, row.epoch, EventKind::Held, None, now_ms));
    mutations
}

/// A cancellation intent for one invocation and its truthful result. It
/// never relabels a dispatch as never started and never undoes an outcome.
pub fn decide_cancel(
    row: &InvocationRow,
    attempt: Option<&AttemptRow>,
    now_ms: i64,
) -> Result<(Cancellation, Vec<Mutation>), StoreError> {
    use InvocationState as S;
    Ok(match row.state {
        S::Succeeded => (Cancellation::AlreadyAccepted, Vec::new()),
        S::Failed if row.epoch > 0 => (Cancellation::AlreadyAccepted, Vec::new()),
        // Settled without ever being dispatched: there is nothing to cancel.
        S::Cancelled | S::Skipped | S::UpstreamFailed | S::Failed => {
            (Cancellation::CancelledBeforeDispatch, Vec::new())
        }
        S::Held if row.cancel_requested => (Cancellation::HeldForRecovery, Vec::new()),
        S::Held => (
            Cancellation::HeldForRecovery,
            vec![update(row, |set| set.cancel_requested = true)],
        ),
        S::Waiting | S::Ready | S::Deferred if row.epoch == 0 => {
            let mut mutations = settle(row, S::Cancelled, None, now_ms);
            if let Some(Mutation::UpdateInvocation { set, .. }) = mutations.first_mut() {
                set.cancel_requested = true;
            }
            (Cancellation::CancelledBeforeDispatch, mutations)
        }
        // The last dispatch ended cooperatively under its own fence and
        // committed its checkpoint: nothing of it is unresolved. Only the
        // re-entry is cancelled, before its dispatch; the ended attempt and
        // its checkpoint are not rewritten.
        S::Deferred => {
            let mut mutations = settle(row, S::Cancelled, None, now_ms);
            if let Some(Mutation::UpdateInvocation { set, .. }) = mutations.first_mut() {
                set.cancel_requested = true;
            }
            mutations.extend(protect::release_lost(row));
            // So did its limit slots.
            mutations.extend(attempt.map_or_else(Vec::new, |attempt| {
                crate::limits::release(&row.id, attempt, now_ms)
            }));
            (Cancellation::CancelledBeforeDispatch, mutations)
        }
        S::Running => match attempt {
            Some(attempt) if attempt.state == AttemptState::Running => (
                Cancellation::HeldForRecovery,
                hold(
                    row,
                    Some(attempt),
                    true,
                    HoldReason::CancelledAfterAdmission,
                    now_ms,
                ),
            ),
            _ => return corrupt("running invocation without a running attempt"),
        },
        // Dispatched before: a lost attempt may still be executing, and a
        // failed one ran. Neither is "never started", so the intent holds
        // the invocation and a scheduled retry is never armed.
        S::Waiting | S::Ready | S::RetryWait => (
            Cancellation::HeldForRecovery,
            hold(row, None, true, HoldReason::CancelledAfterAdmission, now_ms),
        ),
    })
}
