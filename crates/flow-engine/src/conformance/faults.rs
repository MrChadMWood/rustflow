//! The decision-level fault corpus of the protected path.
//!
//! One once-only operation with a dependant and a rival run of the same
//! target is driven through every crash point between admission, dispatch,
//! completion and resolution, then through every truthful operator
//! resolution, each with its own commit lost or its acknowledgement lost.
//! A small model of the truth (did the body run, was its result kept, what
//! did the operator record) says what must hold after every step. The
//! failure the corpus exists to prevent is a duplicated effect: a second
//! body run on one target that no recorded authorisation permitted.
//!
//! The target is ordered, and the next day's run of its stream must never
//! pass it: it is admitted exactly when an accepted success of the target
//! day exists, and otherwise waits, never skipped by a hold.
//!
//! The list is data ([`scenarios`]) and the runner uses only engine
//! commands, so the same list runs on every backend. All scenarios share
//! one deployment; each has its own target and runs.
//!
//! A second list ([`checkpoint_scenarios`]) does the same for a checkpoint
//! task: every crash point around the deferral commit and the re-entry
//! claim, under both loss policies. There the failure to prevent is a
//! segment started cold, or from any checkpoint but the latest committed.
//!
//! A third list ([`admission_scenarios`]) drives a task with an asset
//! input through every crash point around its first admission, under both
//! loss policies, with and without a newer record of its input accepted
//! after it. There the failure to prevent is an input that moves (S07): a
//! dispatch given other slices than the first committed admission pinned.

use super::admission::{record, slices, source};
use super::automation::write;
use super::protected::{asset, repeat, resolution, scoped};
use super::*;
use crate::decide::AssetInput;
use crate::partition::{AssetPartitionSpec, DomainSpec, ExtentSpec, InputPort, Missing, TaskPorts};
use flow_store_api::HoldReason;
use flow_store_api::partitions::AssetInputState;

/// Where the worker, or the commit of a command, is lost.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Crash {
    /// The claim's commit is lost: nothing was admitted.
    ClaimCommitLost,
    /// The claim committed but the worker never learned it.
    ClaimAcknowledgementLost,
    /// Admitted; the worker dies before the body.
    BeforeBody,
    /// The body ran, at least in part; the worker dies without a result.
    DuringBody,
    /// The body ran and its result is retained; the lease ends first.
    AfterBody,
    /// The completion's commit is lost and the worker repeats it in time.
    CompleteCommitLostThenRetried,
    /// The completion's commit is lost and the lease ends before a retry.
    CompleteCommitLostThenExpired,
    /// The completion committed; its acknowledgement is lost.
    CompleteAcknowledgementLost,
    /// An accepted failure after the body started.
    FailedAfterStart,
    /// An accepted failure whose body provably never started.
    FailedBeforeStart,
    /// Cancelled after admission, before the body.
    CancelledBeforeBody,
    /// Cancelled while the body runs.
    CancelledDuringBody,
    /// The recovery that records the hold loses its commit once.
    RecoveryCommitLost,
}

pub const CRASHES: &[Crash] = &[
    Crash::ClaimCommitLost,
    Crash::ClaimAcknowledgementLost,
    Crash::BeforeBody,
    Crash::DuringBody,
    Crash::AfterBody,
    Crash::CompleteCommitLostThenRetried,
    Crash::CompleteCommitLostThenExpired,
    Crash::CompleteAcknowledgementLost,
    Crash::FailedAfterStart,
    Crash::FailedBeforeStart,
    Crash::CancelledBeforeBody,
    Crash::CancelledDuringBody,
    Crash::RecoveryCommitLost,
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Act {
    Reconcile,
    NonStart,
    Release,
    Repeat,
    Abandon,
}

/// What happens to an operation that became eligible again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Tail {
    /// It is dispatched, runs and succeeds.
    Runs,
    /// It is dispatched, runs and its lease is lost again.
    LostAgain,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Scenario {
    pub crash: Crash,
    /// Operator actions in order, each with the fault of its own commit.
    pub script: Vec<(Act, Option<CommitFault>)>,
    pub tail: Tail,
}

/// What a crash leaves behind, as far as the operator can truthfully know.
struct Aftermath {
    held: bool,
    body_ran: bool,
    result_kept: bool,
    accepted_failure: bool,
    cancelled: bool,
}

fn aftermath(crash: Crash) -> Aftermath {
    use Crash::*;
    Aftermath {
        held: !matches!(
            crash,
            ClaimCommitLost
                | CompleteCommitLostThenRetried
                | CompleteAcknowledgementLost
                | FailedBeforeStart
        ),
        body_ran: !matches!(
            crash,
            ClaimCommitLost
                | ClaimAcknowledgementLost
                | BeforeBody
                | FailedBeforeStart
                | CancelledBeforeBody
        ),
        result_kept: matches!(crash, AfterBody | CompleteCommitLostThenExpired),
        accepted_failure: crash == FailedAfterStart,
        cancelled: matches!(crash, CancelledBeforeBody | CancelledDuringBody),
    }
}

/// Every action order a truthful operator may record for this aftermath.
fn scripts(after: &Aftermath) -> Vec<Vec<Act>> {
    use Act::*;
    if !after.held {
        return vec![Vec::new()];
    }
    let mut scripts = vec![
        vec![],
        vec![Release],
        vec![Abandon],
        vec![Abandon, Release],
        vec![Release, Abandon],
    ];
    if !after.cancelled {
        scripts.extend([vec![Repeat], vec![Release, Repeat]]);
    }
    if !after.body_ran && !after.accepted_failure {
        scripts.extend([vec![NonStart], vec![Release, NonStart]]);
    }
    if after.result_kept && !after.accepted_failure {
        scripts.extend([vec![Reconcile], vec![Release, Reconcile]]);
    }
    scripts
}

/// The whole corpus, in a fixed order.
pub fn scenarios() -> Vec<Scenario> {
    let mut all = Vec::new();
    for &crash in CRASHES {
        let after = aftermath(crash);
        for script in scripts(&after) {
            // Each action's commit is lost, or its acknowledgement, one at a time.
            let mut faults = vec![vec![None; script.len()]];
            for position in 0..script.len() {
                for fault in [CommitFault::AcknowledgementLost, CommitFault::CommitLost] {
                    let mut one = vec![None; script.len()];
                    one[position] = Some(fault);
                    faults.push(one);
                }
            }
            let eligible_again = if after.held {
                matches!(script.last(), Some(Act::Repeat))
                    || (script.last() == Some(&Act::NonStart) && !after.cancelled)
            } else {
                matches!(crash, Crash::ClaimCommitLost | Crash::FailedBeforeStart)
            };
            let tails: &[Tail] = if eligible_again {
                &[Tail::Runs, Tail::LostAgain]
            } else {
                &[Tail::Runs]
            };
            for faults in &faults {
                for &tail in tails {
                    all.push(Scenario {
                        crash,
                        script: script.iter().copied().zip(faults.iter().copied()).collect(),
                        tail,
                    });
                }
            }
        }
    }
    all
}

/// Size of [`scenarios`].
pub const EXPECTED_PROTECTED_SCENARIOS: usize = 327;
/// Both corpora; every backend runs exactly this many.
pub const EXPECTED_SCENARIOS: usize =
    EXPECTED_PROTECTED_SCENARIOS + EXPECTED_CHECKPOINT_SCENARIOS + EXPECTED_ADMISSION_SCENARIOS;

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Report {
    pub scenarios: usize,
    /// Scenarios that passed through a hold.
    pub held: usize,
    /// Admissions of a target, over all scenarios.
    pub dispatches: usize,
    /// Body runs of a target, over all scenarios.
    pub effects: usize,
    /// Operator actions recorded.
    pub resolutions: usize,
    /// Commands whose commit was lost or unacknowledged.
    pub faults: usize,
}

/// The truth the engine cannot see, and what it must therefore guarantee.
struct World<'a, B: Backend> {
    h: &'a Harness<B>,
    e: &'a mut E<B>,
    worker: String,
    other_worker: String,
    target: InvocationId,
    child: InvocationId,
    rival: InvocationId,
    /// The next day of the target's stream.
    next: InvocationId,
    label: String,
    /// Body runs so far.
    effects: u32,
    /// A recorded, unconsumed permission for one more dispatch.
    authorised: bool,
    /// Nothing may be dispatched until an operator action says so.
    barred: bool,
    result: Option<Envelope>,
    lost: Option<Admission>,
    report: &'a mut Report,
}

impl<B: Backend> World<'_, B> {
    fn state(&mut self) -> InvocationState {
        state(self.e, &self.target)
    }

    /// The only way a body ever runs. A dispatch after an earlier body run
    /// that no recorded authorisation covers is the duplicated effect.
    fn dispatch(&mut self) -> Admission {
        let admission = admit(self.e, &self.worker, &self.target);
        assert!(
            !self.barred && (self.effects == 0 || self.authorised),
            "{}: dispatched again after {} unresolved body run(s)",
            self.label,
            self.effects
        );
        self.authorised = false;
        self.report.dispatches += 1;
        admission
    }

    fn body(&mut self) {
        self.effects += 1;
        self.report.effects += 1;
    }

    fn lose_lease(&mut self) {
        self.h.controls.advance(i64::from(LEASE) + SLACK);
    }

    fn fault(&mut self, fault: CommitFault) {
        self.h.controls.fail_next_commit(fault);
        self.report.faults += 1;
    }

    /// No worker is given the target, and the rival run cannot pass it.
    fn nothing_dispatches(&mut self) {
        for worker in [self.worker.clone(), self.other_worker.clone()] {
            let dispatched = claim(self.e, &worker, &self.target).is_some();
            assert!(!dispatched, "{}: dispatched while barred", self.label);
        }
        let blocked = verdict(self.e, &self.rival, &self.other_worker);
        assert_ne!(blocked, Verdict::Admit, "{}: rival not blocked", self.label);
        assert!(claim(self.e, &self.other_worker, &self.rival).is_none());
        let next = claim(self.e, &self.other_worker, &self.next).is_some();
        assert!(
            !next,
            "{}: the next day passed its unresolved predecessor",
            self.label
        );
    }

    fn held(&mut self, reason: HoldReason) -> i64 {
        self.barred = true;
        assert_eq!(self.state(), InvocationState::Held, "{}", self.label);
        assert_eq!(
            self.e.recover_expired(&self.target).unwrap(),
            Recovery::Held
        );
        let view = self.e.hold(&self.target, None).unwrap().unwrap();
        assert_eq!(view.detail.hold.reason, reason, "{}", self.label);
        assert!(view.detail.resolutions.is_empty());
        self.nothing_dispatches();
        view.detail.hold.epoch
    }
}

fn request_for<B: Backend>(world: &World<'_, B>, epoch: i64, act: Act) -> ResolveRequest {
    let action = match act {
        Act::Reconcile => Resolve::ReconcileCompletion(Box::new(
            world.result.clone().expect("a reconciled result was kept"),
        )),
        Act::NonStart => Resolve::EstablishedNonStart,
        Act::Release => Resolve::ReleaseExclusion,
        Act::Repeat => repeat(),
        Act::Abandon => Resolve::Abandon,
    };
    resolution(&world.target, epoch, action)
}

/// A daily run of `day` (1 or 2) of the scenario's stream.
fn daily(run: String, day: u32) -> RunRequest {
    let at = |day: u32| format!("2026-01-{day:02}T00:00:00Z");
    let start = if day == 1 {
        "2025-12-31T00:00:00Z".to_owned()
    } else {
        at(day - 1)
    };
    let context = serde_json::json!({"kind": "schedule", "scheduled_at": at(day),
        "interval": {"start": start, "end": at(day)}});
    RunRequest::with_context(Some(run), crate::context_document(&context).unwrap())
}

fn ordered(stream: &str) -> serde_json::Value {
    serde_json::json!({"by": "interval", "after": "previous", "requires": "succeeded",
        "otherwise": "skip", "unit": "strict", "stream": stream, "start": "20260101T000000Z"})
}

/// Run one scenario on its own target. `ordinal` makes its names unique.
pub fn run<B: Backend>(
    h: &Harness<B>,
    e: &mut E<B>,
    workers: (&str, &str),
    ordinal: usize,
    scenario: &Scenario,
    report: &mut Report,
) {
    let label = format!("scenario {ordinal} {scenario:?}");
    let mut target = scoped(
        "target",
        vec![asset(&format!("fault:{ordinal}"), Some("d1"))],
        true,
    );
    target.retry = Some(RetryPolicy::fixed(2, DELAY as u64));
    let mut plan = plan_of(vec![
        after("child", TriggerRule::AllSuccess, &["target"]),
        target,
    ]);
    let stream = format!("fault:{ordinal}");
    plan.order.insert("target".into(), ordered(&stream));
    let run = e.submit(&plan, &daily(format!("f{ordinal}"), 1)).unwrap();
    let rival = e
        .submit(&plan, &daily(format!("f{ordinal}-rival"), 1))
        .unwrap();
    let mut following = plan_of(vec![task("next")]);
    following.order.insert("next".into(), ordered(&stream));
    let next = e
        .submit(&following, &daily(format!("f{ordinal}-next"), 2))
        .unwrap();
    let commit = format!("f{ordinal}-ok");
    let after = aftermath(scenario.crash);
    let mut w = World {
        h,
        e,
        worker: workers.0.to_owned(),
        other_worker: workers.1.to_owned(),
        target: id(&run, "target"),
        child: id(&run, "child"),
        rival: id(&rival, "target"),
        next: id(&next, "next"),
        label,
        effects: 0,
        authorised: false,
        barred: false,
        result: None,
        lost: None,
        report,
    };
    w.report.scenarios += 1;

    use Crash::*;
    let hold_reason = if after.accepted_failure {
        HoldReason::AcceptedFailure
    } else if after.cancelled {
        HoldReason::CancelledAfterAdmission
    } else {
        HoldReason::PriorDispatchUnresolved
    };
    match scenario.crash {
        ClaimCommitLost => {
            w.fault(CommitFault::CommitLost);
            let lost = w.e.claim(&w.worker, &Selector::only(&w.target), LEASE);
            assert!(matches!(lost, Err(Error::CommitUnknown)), "{}", w.label);
            assert_eq!(w.state(), InvocationState::Ready);
        }
        ClaimAcknowledgementLost => {
            w.fault(CommitFault::AcknowledgementLost);
            let lost = w.e.claim(&w.worker, &Selector::only(&w.target), LEASE);
            assert!(matches!(lost, Err(Error::CommitUnknown)), "{}", w.label);
            w.report.dispatches += 1;
            // Admitted in the store; the worker cannot know and never runs it.
            assert_eq!(w.state(), InvocationState::Running);
            assert!(claim(w.e, &w.worker, &w.target).is_none());
            w.lose_lease();
            assert_eq!(w.e.recover_expired(&w.target).unwrap(), Recovery::Held);
        }
        BeforeBody | DuringBody | AfterBody | RecoveryCommitLost => {
            let admission = w.dispatch();
            if scenario.crash != BeforeBody {
                w.body();
            }
            if scenario.crash == AfterBody {
                w.result = Some(succeed(&admission, &commit));
            }
            w.lose_lease();
            if let Some(result) = &w.result {
                rejected(w.e.complete(result), Rejection::Stale);
            }
            if scenario.crash == RecoveryCommitLost {
                w.fault(CommitFault::CommitLost);
                let lost = w.e.recover_expired(&w.target);
                assert!(matches!(lost, Err(Error::CommitUnknown)), "{}", w.label);
                // Not held yet, and still not dispatchable to anyone.
                assert_eq!(w.state(), InvocationState::Running);
                w.barred = true;
                w.nothing_dispatches();
            }
            assert_eq!(w.e.recover_expired(&w.target).unwrap(), Recovery::Held);
            w.lost = Some(admission);
        }
        CompleteCommitLostThenRetried
        | CompleteCommitLostThenExpired
        | CompleteAcknowledgementLost => {
            let admission = w.dispatch();
            w.body();
            let result = succeed(&admission, &commit);
            let acknowledged = scenario.crash == CompleteAcknowledgementLost;
            w.fault(if acknowledged {
                CommitFault::AcknowledgementLost
            } else {
                CommitFault::CommitLost
            });
            let unknown = w.e.complete(&result);
            assert!(matches!(unknown, Err(Error::CommitUnknown)), "{}", w.label);
            // Resolved by identity, never by assuming a rollback.
            assert_eq!(w.e.lookup(&commit).unwrap().is_some(), acknowledged);
            if scenario.crash == CompleteCommitLostThenExpired {
                w.lose_lease();
                rejected(w.e.complete(&result), Rejection::Stale);
                assert_eq!(w.e.recover_expired(&w.target).unwrap(), Recovery::Held);
                w.result = Some(result);
                w.lost = Some(admission);
            } else {
                let receipt = w.e.complete(&result).unwrap();
                assert_eq!(receipt.completion, result.completion());
                w.barred = true;
            }
        }
        FailedAfterStart | FailedBeforeStart => {
            let admission = w.dispatch();
            let started = scenario.crash == FailedAfterStart;
            if started {
                w.body();
            }
            let mut failure = fail(&admission, &format!("f{ordinal}-failed"), "boom");
            failure.status = Status::Failed {
                class: "boom".into(),
                body_started: if started {
                    BodyStarted::Unknown
                } else {
                    BodyStarted::No
                },
                retry_after_ms: None,
            };
            let receipt = w.e.complete(&failure).unwrap();
            assert_eq!(w.e.complete(&failure).unwrap(), receipt);
            if started {
                w.lost = Some(admission);
            } else {
                assert_eq!(w.state(), InvocationState::RetryWait);
                w.h.controls.advance(DELAY + SLACK);
            }
        }
        CancelledBeforeBody | CancelledDuringBody => {
            let admission = w.dispatch();
            if scenario.crash == CancelledDuringBody {
                w.body();
            }
            assert_eq!(w.e.cancel(&w.target).unwrap(), C::HeldForRecovery);
            rejected(
                w.e.complete(&succeed(&admission, &commit)),
                Rejection::Stale,
            );
            w.lost = Some(admission);
        }
    }

    // The operator's part.
    let mut abandoned = false;
    let mut released = false;
    let mut closed = !after.held;
    let mut never_started = false;
    if after.held {
        w.report.held += 1;
        let epoch = w.held(hold_reason);
        // What contradicts the record is refused and leaves no trace.
        if after.accepted_failure {
            let non_start = request_for(&w, epoch, Act::NonStart);
            rejected(w.e.resolve(&non_start), Rejection::Conflict);
        }
        if after.cancelled {
            let again = request_for(&w, epoch, Act::Repeat);
            rejected(w.e.resolve(&again), Rejection::Conflict);
        }
        let mut bare = request_for(&w, epoch, Act::Release);
        bare.evidence = None;
        rejected(w.e.resolve(&bare), Rejection::Invalid);
        let view = w.e.hold(&w.target, Some(epoch)).unwrap().unwrap();
        assert!(view.detail.resolutions.is_empty(), "{}", w.label);

        for (position, (act, fault)) in scenario.script.iter().enumerate() {
            let request = request_for(&w, epoch, *act);
            let before = w.state();
            let recorded = match fault {
                None => {
                    let recorded = w.e.resolve(&request).unwrap();
                    assert!(!recorded.replayed, "{}", w.label);
                    recorded
                }
                Some(fault) => {
                    w.fault(*fault);
                    let unknown = w.e.resolve(&request);
                    assert!(matches!(unknown, Err(Error::CommitUnknown)), "{}", w.label);
                    let took_effect = *fault == CommitFault::AcknowledgementLost;
                    if !took_effect {
                        // Nothing was recorded: everything is as it was.
                        assert_eq!(w.state(), before, "{}", w.label);
                        let view = w.e.hold(&w.target, Some(epoch)).unwrap().unwrap();
                        assert_eq!(view.detail.resolutions.len(), position);
                        if before == InvocationState::Held {
                            w.nothing_dispatches();
                        }
                    }
                    let recorded = w.e.resolve(&request).unwrap();
                    assert_eq!(recorded.replayed, took_effect, "{}", w.label);
                    recorded
                }
            };
            w.report.resolutions += 1;
            // Recorded once: a repeat finds the same record and changes nothing.
            let after_action = w.state();
            let replay = w.e.resolve(&request).unwrap();
            assert!(replay.replayed && replay.record == recorded.record);
            assert_eq!(w.state(), after_action, "{}", w.label);
            match act {
                Act::Release => {
                    released = true;
                    closed = abandoned;
                    assert_eq!(after_action, before, "{}: release moved it", w.label);
                }
                Act::Abandon => {
                    abandoned = true;
                    closed = released;
                    assert_eq!(after_action, InvocationState::Cancelled);
                    // An abandoned hold vetoes them; a closed one is history.
                    let refusal = if closed {
                        Rejection::Stale
                    } else {
                        Rejection::Conflict
                    };
                    for vetoed in [Act::NonStart, Act::Repeat] {
                        let vetoed = request_for(&w, epoch, vetoed);
                        rejected(w.e.resolve(&vetoed), refusal);
                    }
                }
                Act::Repeat => {
                    closed = true;
                    w.authorised = true;
                    w.barred = false;
                    assert_eq!(after_action, InvocationState::Ready);
                }
                Act::NonStart => {
                    closed = true;
                    never_started = true;
                    w.barred = after.cancelled;
                    assert_eq!(
                        after_action,
                        if after.cancelled {
                            InvocationState::Cancelled
                        } else {
                            InvocationState::Ready
                        }
                    );
                }
                Act::Reconcile => {
                    closed = true;
                    assert_eq!(after_action, InvocationState::Succeeded);
                    let receipt = w.e.lookup(&commit).unwrap().unwrap();
                    let kept = w.result.as_ref().unwrap();
                    assert_eq!(receipt.completion, kept.completion());
                }
            }
            if w.barred {
                // Still nothing may be dispatched; a released or abandoned
                // target keeps its admission against the rival.
                for worker in [w.worker.clone(), w.other_worker.clone()] {
                    assert!(claim(w.e, &worker, &w.target).is_none(), "{}", w.label);
                }
            }
        }
    }

    // What became eligible again runs, or is lost once more.
    let mut held_again = false;
    if matches!(
        w.state(),
        InvocationState::Ready | InvocationState::RetryWait
    ) {
        let admission = w.dispatch();
        w.body();
        match scenario.tail {
            Tail::Runs => {
                let ok = format!("f{ordinal}-again");
                w.e.complete(&succeed(&admission, &ok)).unwrap();
            }
            Tail::LostAgain => {
                w.lose_lease();
                assert_eq!(w.e.recover_expired(&w.target).unwrap(), Recovery::Held);
                held_again = true;
            }
        }
        w.barred = true;
    }

    // The end state, against the truth.
    let end = w.state();
    for worker in [w.worker.clone(), w.other_worker.clone()] {
        assert!(claim(w.e, &worker, &w.target).is_none(), "{}", w.label);
    }
    let open =
        w.e.holds(None, MAX_DISCOVERY_PAGE)
            .unwrap()
            .iter()
            .any(|hold| hold.run == w.target.run);
    assert_eq!(open, held_again || !closed, "{}: {end:?}", w.label);
    drain(w.e);
    let child = state(w.e, &w.child);
    match end {
        InvocationState::Succeeded => assert_eq!(child, InvocationState::Ready),
        InvocationState::Held => assert_eq!(child, InvocationState::Waiting),
        InvocationState::Cancelled => assert!(child.is_terminal(), "{}", w.label),
        other => panic!("{}: ended {other:?}", w.label),
    }
    assert!(claim(w.e, &w.worker, &w.child).is_none() || end == InvocationState::Succeeded);
    // The rival run of the same target is admitted only when the target is
    // established never to have run and will not run: otherwise two runs
    // would both have written it.
    let rival_free = end == InvocationState::Cancelled && never_started;
    let rival_ran = match claim(w.e, &w.other_worker, &w.rival) {
        Some(admission) => {
            assert!(
                rival_free && w.effects == 0,
                "{}: rival dispatched",
                w.label
            );
            let ok = format!("f{ordinal}-rival");
            w.e.complete(&succeed(&admission, &ok)).unwrap();
            true
        }
        None => {
            assert!(!rival_free, "{}: rival still blocked", w.label);
            false
        }
    };
    // The next day passes only an accepted success of its predecessor day;
    // a held or still-live day is never skipped over.
    match claim(w.e, &w.other_worker, &w.next) {
        Some(_) => assert!(
            end == InvocationState::Succeeded || rival_ran,
            "{}: the next day passed {end:?}",
            w.label
        ),
        None => {
            assert!(
                end != InvocationState::Succeeded && !rival_ran,
                "{}: the next day missed its predecessor's success",
                w.label
            );
            assert_eq!(state(w.e, &w.next), InvocationState::Ready, "{}", w.label);
        }
    }
    // One body run, plus one per recorded repeat authorisation: never more.
    let repeats = scenario
        .script
        .iter()
        .filter(|(act, _)| *act == Act::Repeat)
        .count() as u32;
    assert!(
        w.effects <= 1 + repeats,
        "{}: {} effects",
        w.label,
        w.effects
    );
}

/// Run both corpora on one deployment.
pub fn run_all<B: Backend>(h: &mut Harness<B>) -> Report {
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    let other = e.register_worker("other", "other-host").unwrap();
    let mut report = Report::default();
    for (ordinal, scenario) in scenarios().iter().enumerate() {
        run(h, &mut e, (&worker, &other), ordinal, scenario, &mut report);
    }
    for (ordinal, scenario) in checkpoint_scenarios().iter().enumerate() {
        run_checkpoint(h, &mut e, (&worker, &other), ordinal, scenario, &mut report);
    }
    let mut store = h.connect();
    for (ordinal, scenario) in admission_scenarios().iter().enumerate() {
        run_admission(
            h,
            &mut store,
            &mut e,
            &worker,
            ordinal,
            scenario,
            &mut report,
        );
    }
    report
}

/// Where a checkpoint task's worker, or the commit of a command, is lost
/// around the deferral commit and the re-entry claim.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeferCrash {
    /// The deferral's commit is lost and the worker repeats it in time.
    DeferCommitLostThenRetried,
    /// The deferral's commit is lost and the lease ends before a retry.
    DeferCommitLostThenExpired,
    /// The deferral committed; the worker repeats it and reads it back.
    DeferAcknowledgementLostThenRetried,
    /// The deferral committed; the worker dies and never asks again.
    DeferAcknowledgementLostThenSilent,
    /// The cancellation of a waiting deferral loses its commit once.
    WaitingCancelCommitLost,
    /// The cancellation of a waiting deferral loses its acknowledgement.
    WaitingCancelAcknowledgementLost,
    /// The re-entry claim's commit is lost: nothing was admitted.
    ReentryClaimCommitLost,
    /// The re-entry claim committed but the worker never learned it.
    ReentryClaimAcknowledgementLost,
    /// Re-entered; the worker dies before the body.
    ReentryLostBeforeBody,
    /// Re-entered; the worker dies in the body.
    ReentryLostDuringBody,
    /// The recovery of a lost re-entry loses its commit once.
    ReentryRecoveryCommitLost,
    /// The re-entry's own deferral loses its commit and the lease ends.
    SecondDeferCommitLostThenExpired,
    /// The re-entry's own deferral committed; its acknowledgement is lost.
    SecondDeferAcknowledgementLost,
}

pub const DEFER_CRASHES: &[DeferCrash] = &[
    DeferCrash::DeferCommitLostThenRetried,
    DeferCrash::DeferCommitLostThenExpired,
    DeferCrash::DeferAcknowledgementLostThenRetried,
    DeferCrash::DeferAcknowledgementLostThenSilent,
    DeferCrash::WaitingCancelCommitLost,
    DeferCrash::WaitingCancelAcknowledgementLost,
    DeferCrash::ReentryClaimCommitLost,
    DeferCrash::ReentryClaimAcknowledgementLost,
    DeferCrash::ReentryLostBeforeBody,
    DeferCrash::ReentryLostDuringBody,
    DeferCrash::ReentryRecoveryCommitLost,
    DeferCrash::SecondDeferCommitLostThenExpired,
    DeferCrash::SecondDeferAcknowledgementLost,
];

/// What the segment that finally runs does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Continuation {
    Completes,
    /// It defers once more, wakes and completes.
    DefersAgain,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckpointScenario {
    pub crash: DeferCrash,
    /// The task's loss policy is `retry_safe` rather than the default hold.
    pub retry_safe: bool,
    pub tail: Continuation,
}

/// The checkpoint corpus, in a fixed order.
pub fn checkpoint_scenarios() -> Vec<CheckpointScenario> {
    let mut all = Vec::new();
    for &crash in DEFER_CRASHES {
        let cancelled = matches!(
            crash,
            DeferCrash::WaitingCancelCommitLost | DeferCrash::WaitingCancelAcknowledgementLost
        );
        for retry_safe in [false, true] {
            for tail in [Continuation::Completes, Continuation::DefersAgain] {
                // A cancelled deferral has no continuation to vary.
                if cancelled && tail == Continuation::DefersAgain {
                    continue;
                }
                all.push(CheckpointScenario {
                    crash,
                    retry_safe,
                    tail,
                });
            }
        }
    }
    all
}

/// Size of [`checkpoint_scenarios`].
pub const EXPECTED_CHECKPOINT_SCENARIOS: usize = 48;

fn checkpoint_contract() -> String {
    blob_digest(b"checkpoint-codec")
}

/// The truth of one checkpoint task: which checkpoint is committed last.
/// The failures this corpus exists to prevent are a segment started cold
/// after a checkpoint was committed, a segment started from any checkpoint
/// but the latest, and two live segments.
struct Segments<'a, B: Backend> {
    h: &'a Harness<B>,
    e: &'a mut E<B>,
    worker: String,
    other_worker: String,
    target: InvocationId,
    rival: InvocationId,
    label: String,
    ordinal: usize,
    /// The bytes of the latest committed checkpoint.
    committed: Option<Vec<u8>>,
    /// The first committed checkpoint row, which nothing may ever change.
    first: Option<flow_store_api::CheckpointRow>,
    deferrals: u32,
    barred: bool,
    report: &'a mut Report,
}

impl<B: Backend> Segments<'_, B> {
    fn state(&mut self) -> InvocationState {
        state(self.e, &self.target)
    }

    fn fault(&mut self, fault: CommitFault) {
        self.h.controls.fail_next_commit(fault);
        self.report.faults += 1;
    }

    fn lose_lease(&mut self) {
        self.h.controls.advance(i64::from(LEASE) + SLACK);
    }

    fn wake(&mut self) {
        self.h.controls.advance(DELAY + SLACK);
    }

    /// The only way a segment starts: with exactly the latest committed
    /// checkpoint, and with none only when none was ever committed.
    fn dispatch(&mut self) -> Admission {
        let admission = admit(self.e, &self.worker, &self.target);
        assert!(!self.barred, "{}: dispatched while barred", self.label);
        let received = admission.checkpoint.as_ref().map(|row| row.bytes.clone());
        assert_eq!(received, self.committed, "{}: wrong checkpoint", self.label);
        self.report.dispatches += 1;
        self.report.effects += 1;
        admission
    }

    fn request(&mut self, admission: &Admission, bytes: &[u8]) -> Deferral {
        self.deferrals += 1;
        Deferral {
            fence: admission.fence.clone(),
            commit: format!("d{}-{}", self.ordinal, self.deferrals),
            delay_ms: DELAY as u32,
            codec_contract: checkpoint_contract(),
            checkpoint: Value::Inline(bytes.to_vec()),
            report: Vec::new(),
            paced: Vec::new(),
        }
    }

    /// The deferral is committed: the model follows, and the stored row is
    /// what the command was given.
    fn committed(&mut self, request: &Deferral) {
        let Value::Inline(bytes) = &request.checkpoint else {
            unreachable!()
        };
        self.committed = Some(bytes.clone());
        let stored = self.e.checkpoint(&self.target, None).unwrap().unwrap();
        assert_eq!(
            (stored.commit.as_str(), &stored.bytes),
            (request.commit.as_str(), bytes),
            "{}",
            self.label
        );
        assert_eq!(self.state(), InvocationState::Deferred, "{}", self.label);
        assert_eq!(
            row(self.e, &self.target).not_before_ms,
            stored.wake_at_ms,
            "{}",
            self.label
        );
        if self.first.is_none() {
            self.first = Some(stored);
        }
    }

    /// No worker is given the target, and the rival run cannot pass it.
    fn nothing_dispatches(&mut self) {
        for worker in [self.worker.clone(), self.other_worker.clone()] {
            let dispatched = claim(self.e, &worker, &self.target).is_some();
            assert!(!dispatched, "{}: dispatched while barred", self.label);
        }
        let blocked = verdict(self.e, &self.rival, &self.other_worker);
        assert_ne!(blocked, Verdict::Admit, "{}: rival not blocked", self.label);
        assert!(claim(self.e, &self.other_worker, &self.rival).is_none());
    }

    /// A lost dispatch is settled by the loss policy. `checkpointed` says
    /// whether a committed checkpoint exists to re-enter.
    fn recover(&mut self, retry_safe: bool, epoch: i64) {
        let re_enters = retry_safe && self.committed.is_some();
        let recovered = self.e.recover_expired(&self.target).unwrap();
        if re_enters {
            assert_eq!(recovered, Recovery::Ready, "{}", self.label);
            return;
        }
        assert_eq!(recovered, Recovery::Held, "{}", self.label);
        self.barred = true;
        self.report.held += 1;
        let view = self.e.hold(&self.target, None).unwrap().unwrap();
        assert_eq!(
            (view.detail.hold.epoch, view.detail.hold.reason),
            (epoch, HoldReason::PriorDispatchUnresolved),
            "{}",
            self.label
        );
        self.nothing_dispatches();
        // The operator authorises another dispatch; it is a re-entry when
        // a checkpoint is committed and a first segment only when none is.
        let recorded = self
            .e
            .resolve(&resolution(&self.target, epoch, repeat()))
            .unwrap();
        assert!(!recorded.replayed, "{}", self.label);
        self.report.resolutions += 1;
        assert_eq!(self.state(), InvocationState::Ready, "{}", self.label);
        self.barred = false;
    }
}

/// Run one checkpoint scenario on its own target.
pub fn run_checkpoint<B: Backend>(
    h: &Harness<B>,
    e: &mut E<B>,
    workers: (&str, &str),
    ordinal: usize,
    scenario: &CheckpointScenario,
    report: &mut Report,
) {
    let label = format!("checkpoint scenario {ordinal} {scenario:?}");
    let mut target = scoped(
        "target",
        vec![asset(&format!("defer:{ordinal}"), Some("d1"))],
        false,
    );
    target.checkpoint = Some(checkpoint_contract());
    if scenario.retry_safe {
        target.loss_policy = LossPolicy::RetrySafe;
    }
    let plan = plan_of(vec![
        after("child", TriggerRule::AllSuccess, &["target"]),
        target,
    ]);
    let run = e.submit(&plan, &request(&format!("d{ordinal}"))).unwrap();
    let rival = e
        .submit(&plan, &request(&format!("d{ordinal}-rival")))
        .unwrap();
    let child = id(&run, "child");
    let mut w = Segments {
        h,
        e,
        worker: workers.0.to_owned(),
        other_worker: workers.1.to_owned(),
        target: id(&run, "target"),
        rival: id(&rival, "target"),
        label,
        ordinal,
        committed: None,
        first: None,
        deferrals: 0,
        barred: false,
        report,
    };
    w.report.scenarios += 1;
    let unknown = |result: Result<Deferred>, label: &str| {
        assert!(matches!(result, Err(Error::CommitUnknown)), "{label}");
    };

    use DeferCrash::*;
    let mut cancelled = false;
    let first = w.dispatch();
    let request = w.request(&first, b"one");
    match scenario.crash {
        DeferCommitLostThenRetried => {
            w.fault(CommitFault::CommitLost);
            unknown(w.e.defer(&request), &w.label);
            // Nothing was written: the dispatch is live under its fence.
            assert_eq!(w.state(), InvocationState::Running, "{}", w.label);
            assert_eq!(w.e.checkpoint(&w.target, None).unwrap(), None);
            w.e.defer(&request).unwrap();
            w.committed(&request);
        }
        DeferCommitLostThenExpired => {
            w.fault(CommitFault::CommitLost);
            unknown(w.e.defer(&request), &w.label);
            w.lose_lease();
            rejected(w.e.defer(&request), Rejection::Stale);
            assert_eq!(w.e.checkpoint(&w.target, None).unwrap(), None);
            // A lost first segment is held whatever the policy: there is
            // no committed checkpoint to re-enter.
            w.recover(scenario.retry_safe, 1);
        }
        DeferAcknowledgementLostThenRetried | DeferAcknowledgementLostThenSilent => {
            w.fault(CommitFault::AcknowledgementLost);
            unknown(w.e.defer(&request), &w.label);
            w.committed(&request);
            if scenario.crash == DeferAcknowledgementLostThenRetried {
                // Resolved by identity: the same call reads it back.
                let replayed = w.e.defer(&request).unwrap();
                assert_eq!(
                    Some(replayed.wake_at_ms),
                    w.first.as_ref().map(|row| row.wake_at_ms)
                );
            } else {
                // The lease the dead worker held means nothing any more.
                w.lose_lease();
                assert_eq!(
                    w.e.recover_expired(&w.target).unwrap(),
                    Recovery::NotExpired
                );
            }
        }
        WaitingCancelCommitLost | WaitingCancelAcknowledgementLost => {
            w.e.defer(&request).unwrap();
            w.committed(&request);
            let took_effect = scenario.crash == WaitingCancelAcknowledgementLost;
            w.fault(if took_effect {
                CommitFault::AcknowledgementLost
            } else {
                CommitFault::CommitLost
            });
            let lost = w.e.cancel(&w.target);
            assert!(matches!(lost, Err(Error::CommitUnknown)), "{}", w.label);
            let expected = if took_effect {
                InvocationState::Cancelled
            } else {
                InvocationState::Deferred
            };
            assert_eq!(w.state(), expected, "{}", w.label);
            assert_eq!(
                w.e.cancel(&w.target).unwrap(),
                C::CancelledBeforeDispatch,
                "{}",
                w.label
            );
            cancelled = true;
            w.barred = true;
        }
        ReentryClaimCommitLost
        | ReentryClaimAcknowledgementLost
        | ReentryLostBeforeBody
        | ReentryLostDuringBody
        | ReentryRecoveryCommitLost
        | SecondDeferCommitLostThenExpired
        | SecondDeferAcknowledgementLost => {
            w.e.defer(&request).unwrap();
            w.committed(&request);
            // Before the wake nothing is dispatched to anyone.
            w.nothing_dispatches();
            w.wake();
            match scenario.crash {
                ReentryClaimCommitLost => {
                    w.fault(CommitFault::CommitLost);
                    let lost = w.e.claim(&w.worker, &Selector::only(&w.target), LEASE);
                    assert!(matches!(lost, Err(Error::CommitUnknown)), "{}", w.label);
                    assert_eq!(w.state(), InvocationState::Deferred, "{}", w.label);
                }
                ReentryClaimAcknowledgementLost => {
                    w.fault(CommitFault::AcknowledgementLost);
                    let lost = w.e.claim(&w.worker, &Selector::only(&w.target), LEASE);
                    assert!(matches!(lost, Err(Error::CommitUnknown)), "{}", w.label);
                    w.report.dispatches += 1;
                    // Re-entered in the store; the worker never runs it,
                    // and nobody else is given a second live segment.
                    assert_eq!(w.state(), InvocationState::Running, "{}", w.label);
                    w.nothing_dispatches();
                    w.lose_lease();
                    w.recover(scenario.retry_safe, 2);
                }
                ReentryLostBeforeBody | ReentryLostDuringBody | ReentryRecoveryCommitLost => {
                    let lost = w.dispatch();
                    w.lose_lease();
                    rejected(
                        w.e.complete(&succeed(&lost, &format!("d{ordinal}-stale"))),
                        Rejection::Stale,
                    );
                    if scenario.crash == ReentryRecoveryCommitLost {
                        w.fault(CommitFault::CommitLost);
                        let unknown = w.e.recover_expired(&w.target);
                        assert!(matches!(unknown, Err(Error::CommitUnknown)), "{}", w.label);
                        assert_eq!(w.state(), InvocationState::Running, "{}", w.label);
                        w.nothing_dispatches();
                    }
                    w.recover(scenario.retry_safe, 2);
                }
                SecondDeferCommitLostThenExpired => {
                    let second = w.dispatch();
                    let again = w.request(&second, b"two");
                    w.fault(CommitFault::CommitLost);
                    unknown(w.e.defer(&again), &w.label);
                    w.lose_lease();
                    rejected(w.e.defer(&again), Rejection::Stale);
                    // The uncommitted checkpoint does not exist: recovery
                    // re-enters the first one.
                    w.recover(scenario.retry_safe, 2);
                }
                SecondDeferAcknowledgementLost => {
                    let second = w.dispatch();
                    let again = w.request(&second, b"two");
                    w.fault(CommitFault::AcknowledgementLost);
                    unknown(w.e.defer(&again), &w.label);
                    w.committed(&again);
                    assert_eq!(
                        w.e.defer(&again).unwrap().wake_at_ms,
                        row(w.e, &w.target).not_before_ms
                    );
                    w.nothing_dispatches();
                }
                _ => unreachable!(),
            }
        }
    }

    // The continuation: whatever is eligible runs from the latest checkpoint.
    if !cancelled {
        w.wake();
        let mut segment = w.dispatch();
        if scenario.tail == Continuation::DefersAgain {
            let again = w.request(&segment, b"tail");
            w.e.defer(&again).unwrap();
            w.committed(&again);
            w.nothing_dispatches();
            w.wake();
            segment = w.dispatch();
        }
        w.e.complete(&succeed(&segment, &format!("d{ordinal}-ok")))
            .unwrap();
        w.barred = true;
    }

    // The end state, against the truth.
    w.wake();
    let end = w.state();
    for worker in [w.worker.clone(), w.other_worker.clone()] {
        assert!(claim(w.e, &worker, &w.target).is_none(), "{}", w.label);
    }
    let open =
        w.e.holds(None, MAX_DISCOVERY_PAGE)
            .unwrap()
            .iter()
            .any(|hold| hold.run == w.target.run);
    assert!(!open, "{}: a hold stayed open", w.label);
    // No committed checkpoint was ever rewritten.
    assert_eq!(
        w.e.checkpoint(&w.target, w.first.as_ref().map(|row| row.epoch))
            .unwrap(),
        w.first,
        "{}",
        w.label
    );
    drain(w.e);
    let child = state(w.e, &child);
    if cancelled {
        assert_eq!(end, InvocationState::Cancelled, "{}", w.label);
        assert!(child.is_terminal(), "{}", w.label);
    } else {
        assert_eq!(end, InvocationState::Succeeded, "{}", w.label);
        assert_eq!(child, InvocationState::Ready, "{}", w.label);
    }
    // Settled, the target's scope is free for the rival run.
    let rival = admit(w.e, &w.other_worker, &w.rival);
    assert_eq!(rival.checkpoint, None, "{}", w.label);
    w.e.complete(&succeed(&rival, &format!("d{ordinal}-rival")))
        .unwrap();
}

/// Where an asset-input consumer's worker, or the commit of a command, is
/// lost around its first admission.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdmitCrash {
    /// The first claim's commit is lost: nothing was admitted or pinned.
    ClaimCommitLost,
    /// The first claim committed (and pinned) but the worker never learned
    /// it; the lease ends.
    ClaimAcknowledgementLost,
    /// Admitted; the worker dies and the lease ends.
    DispatchLost,
    /// The recovery of a lost dispatch loses its commit once.
    RecoveryCommitLost,
    /// An accepted retryable failure; the retry is admitted.
    FailedThenRetried,
}

pub const ADMIT_CRASHES: &[AdmitCrash] = &[
    AdmitCrash::ClaimCommitLost,
    AdmitCrash::ClaimAcknowledgementLost,
    AdmitCrash::DispatchLost,
    AdmitCrash::RecoveryCommitLost,
    AdmitCrash::FailedThenRetried,
];

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdmissionScenario {
    pub crash: AdmitCrash,
    /// The task's loss policy is `retry_safe` rather than the default hold.
    pub retry_safe: bool,
    /// A newer record of the input slice is accepted after the crash.
    pub newer: bool,
}

/// The admission corpus, in a fixed order.
pub fn admission_scenarios() -> Vec<AdmissionScenario> {
    let mut all = Vec::new();
    for &crash in ADMIT_CRASHES {
        for retry_safe in [false, true] {
            for newer in [false, true] {
                all.push(AdmissionScenario {
                    crash,
                    retry_safe,
                    newer,
                });
            }
        }
    }
    all
}

/// Size of [`admission_scenarios`].
pub const EXPECTED_ADMISSION_SCENARIOS: usize = 20;

const CORPUS_ASSET: &str = "corpus:inputs";
const CORPUS_DOMAIN: &str = "corpus";

/// `consumer` reads slice `s{ordinal}` of `corpus:inputs` (one static
/// domain of a key per scenario), retrying once.
fn admission_plan(retry_safe: bool) -> PlanSpec {
    let mut consumer = task("consumer");
    consumer.retry = Some(RetryPolicy::fixed(1, DELAY as u64));
    if retry_safe {
        consumer.loss_policy = LossPolicy::RetrySafe;
    }
    let mut plan = plan_of(vec![consumer]);
    plan.partitions.domains.insert(
        CORPUS_DOMAIN.into(),
        DomainSpec::Static {
            keys: (0..EXPECTED_ADMISSION_SCENARIOS)
                .map(|ordinal| format!("s{ordinal:02}"))
                .collect(),
        },
    );
    plan.partitions.assets.insert(
        CORPUS_ASSET.into(),
        AssetPartitionSpec {
            domain: CORPUS_DOMAIN.into(),
            extent: ExtentSpec::default(),
        },
    );
    plan.partitions.ports.insert(
        "consumer".into(),
        TaskPorts {
            inputs: vec![InputPort {
                parameter: "inputs".into(),
                asset: CORPUS_ASSET.into(),
                mapping: None,
                missing: Missing::Fail,
                from: None,
            }],
            outputs: Default::default(),
            consumes: Vec::new(),
        },
    );
    plan
}

/// The truth of one consumer: the slices its first committed admission
/// pinned. Every dispatch is given exactly those.
struct Pinned<'a, B: Backend> {
    h: &'a Harness<B>,
    e: &'a mut E<B>,
    worker: String,
    target: InvocationId,
    label: String,
    pinned: Option<Vec<AssetInput>>,
    report: &'a mut Report,
}

impl<B: Backend> Pinned<'_, B> {
    fn fault(&mut self, fault: CommitFault) {
        self.h.controls.fail_next_commit(fault);
        self.report.faults += 1;
    }

    fn dispatch(&mut self) -> Admission {
        let admission = admit(self.e, &self.worker, &self.target);
        match &self.pinned {
            None => self.pinned = Some(admission.asset_inputs.clone()),
            Some(pinned) => {
                assert_eq!(
                    &admission.asset_inputs, pinned,
                    "{}: inputs moved",
                    self.label
                );
            }
        }
        self.report.dispatches += 1;
        self.report.effects += 1;
        admission
    }

    /// A lost dispatch is recovered by its loss policy: `retry_safe` is
    /// ready again, `hold` is held until an operator authorises a repeat.
    fn recover(&mut self, retry_safe: bool, epoch: i64) {
        self.h.controls.advance(i64::from(LEASE) + SLACK);
        let recovered = self.e.recover_expired(&self.target).unwrap();
        if retry_safe {
            assert_eq!(recovered, Recovery::Ready, "{}", self.label);
        } else {
            assert_eq!(recovered, Recovery::Held, "{}", self.label);
            self.report.held += 1;
            self.e
                .resolve(&resolution(&self.target, epoch, repeat()))
                .unwrap();
            self.report.resolutions += 1;
        }
        self.h.controls.advance(DELAY + SLACK);
    }
}

/// Run one admission scenario on its own consumer and input slice.
pub fn run_admission<B: Backend>(
    h: &Harness<B>,
    store: &mut B::Store,
    e: &mut E<B>,
    worker: &str,
    ordinal: usize,
    scenario: &AdmissionScenario,
    report: &mut Report,
) {
    let label = format!("admission scenario {ordinal} {scenario:?}");
    let key = format!("s{ordinal:02}");
    let first = source(e, worker, &format!("a{ordinal}-first"));
    let at = record(e, CORPUS_ASSET, &first, &key, 10);
    write(store, vec![at]).unwrap();
    let context = plan::context_document(
        &serde_json::json!({ "partitions": { CORPUS_DOMAIN: { "keys": [key] } } }),
    )
    .unwrap();
    let run = e
        .submit(
            &admission_plan(scenario.retry_safe),
            &RunRequest::with_context(Some(format!("a{ordinal}")), context),
        )
        .unwrap();
    let mut w = Pinned {
        h,
        e,
        worker: worker.to_owned(),
        target: id(&run, "consumer"),
        label,
        pinned: None,
        report,
    };
    w.report.scenarios += 1;
    let newer = |w: &mut Pinned<'_, B>, store: &mut B::Store| {
        if scenario.newer {
            let commit = source(w.e, &w.worker, &format!("a{ordinal}-newer"));
            let at = record(w.e, CORPUS_ASSET, &commit, &key, 20);
            write(store, vec![at]).unwrap();
        }
    };
    let stored = |store: &mut B::Store, target: &InvocationId| {
        super::automation::read(store, |tx| {
            tx.load_asset_inputs(&target.run, Some(&target.task))
        })
    };

    use AdmitCrash::*;
    let last = match scenario.crash {
        ClaimCommitLost => {
            w.fault(CommitFault::CommitLost);
            let lost = w.e.claim(&w.worker, &Selector::only(&w.target), LEASE);
            assert!(matches!(lost, Err(Error::CommitUnknown)), "{}", w.label);
            assert!(stored(store, &w.target).is_empty(), "{}", w.label);
            // Nothing was pinned: the admission that commits resolves the
            // input afresh, the newer record included.
            newer(&mut w, store);
            let admission = w.dispatch();
            let expected = if scenario.newer {
                format!("a{ordinal}-newer")
            } else {
                first.clone()
            };
            assert_eq!(
                slices(&admission.asset_inputs),
                [(
                    key.as_str(),
                    AssetInputState::Bound,
                    Some(expected.as_str())
                )],
                "{}",
                w.label
            );
            admission
        }
        ClaimAcknowledgementLost => {
            w.fault(CommitFault::AcknowledgementLost);
            let lost = w.e.claim(&w.worker, &Selector::only(&w.target), LEASE);
            assert!(matches!(lost, Err(Error::CommitUnknown)), "{}", w.label);
            // The pins are committed though the worker never saw them.
            let pins = stored(store, &w.target);
            assert_eq!(
                pins.iter()
                    .map(|row| (row.commit.as_deref(), row.epoch))
                    .collect::<Vec<_>>(),
                [(Some(first.as_str()), 1)],
                "{}",
                w.label
            );
            newer(&mut w, store);
            w.recover(scenario.retry_safe, 1);
            let admission = w.dispatch();
            assert_eq!(
                admission.asset_inputs[0].commit.as_deref(),
                Some(first.as_str()),
                "{}",
                w.label
            );
            admission
        }
        DispatchLost | RecoveryCommitLost => {
            w.dispatch();
            newer(&mut w, store);
            if scenario.crash == RecoveryCommitLost {
                w.h.controls.advance(i64::from(LEASE) + SLACK);
                w.fault(CommitFault::CommitLost);
                let lost = w.e.recover_expired(&w.target);
                assert!(matches!(lost, Err(Error::CommitUnknown)), "{}", w.label);
            }
            w.recover(scenario.retry_safe, 1);
            w.dispatch()
        }
        FailedThenRetried => {
            let admission = w.dispatch();
            newer(&mut w, store);
            w.e.complete(&fail(
                &admission,
                &format!("a{ordinal}-failed"),
                "transient",
            ))
            .unwrap();
            w.h.controls.advance(DELAY + SLACK);
            w.dispatch()
        }
    };
    w.e.complete(&succeed(&last, &format!("a{ordinal}-done")))
        .unwrap();
    assert_eq!(
        state(w.e, &w.target),
        InvocationState::Succeeded,
        "{}",
        w.label
    );
    // The stored pins are the first committed admission's, at its epoch.
    let pinned = w.pinned.clone().expect("dispatched");
    let rows = stored(store, &w.target);
    assert_eq!(rows.len(), pinned.len(), "{}", w.label);
    for (row, input) in rows.iter().zip(&pinned) {
        assert_eq!(
            (&row.partition_key, &row.commit, row.state),
            (&input.key, &input.commit, input.state),
            "{}",
            w.label
        );
    }
    assert!(
        rows.iter().all(|row| row.epoch == rows[0].epoch),
        "{}",
        w.label
    );
}
