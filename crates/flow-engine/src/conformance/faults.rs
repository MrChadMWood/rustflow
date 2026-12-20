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
//! The list is data ([`scenarios`]) and the runner uses only engine
//! commands, so the same list runs on every backend. All scenarios share
//! one deployment; each has its own target and runs.

use super::protected::{asset, repeat, resolution, scoped};
use super::*;
use flow_store_api::HoldReason;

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

/// Size of [`scenarios`]; every backend runs exactly this many.
pub const EXPECTED_SCENARIOS: usize = 327;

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
    let plan = plan_of(vec![
        after("child", TriggerRule::AllSuccess, &["target"]),
        target,
    ]);
    let run = e.submit(&plan, &request(&format!("f{ordinal}"))).unwrap();
    let rival = e
        .submit(&plan, &request(&format!("f{ordinal}-rival")))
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
    match claim(w.e, &w.other_worker, &w.rival) {
        Some(admission) => {
            assert!(
                rival_free && w.effects == 0,
                "{}: rival dispatched",
                w.label
            );
            let ok = format!("f{ordinal}-rival");
            w.e.complete(&succeed(&admission, &ok)).unwrap();
        }
        None => assert!(!rival_free, "{}: rival still blocked", w.label),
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

/// Run the whole corpus on one deployment.
pub fn run_all<B: Backend>(h: &mut Harness<B>) -> Report {
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    let other = e.register_worker("other", "other-host").unwrap();
    let mut report = Report::default();
    for (ordinal, scenario) in scenarios().iter().enumerate() {
        run(h, &mut e, (&worker, &other), ordinal, scenario, &mut report);
    }
    report
}
