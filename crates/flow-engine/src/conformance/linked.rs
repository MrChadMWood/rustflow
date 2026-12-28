//! Linked runs and restore on every backend.
//!
//! Carries the meaning of the route-based rerun and restore tests over to
//! the engine: `preview_rerun_source` (`plan_preview_rerun` selection,
//! closure and refusal rules), `Mode::LinkedResume`, the recovery
//! copy/validate/activate tests of `preview_recovery` and `restore`, and the
//! installed lanes `ordinary_rerun`, `ordinary_linked_resume` and
//! `ordinary_restore_activation`.

use super::*;
use crate::link::{Action, Reason, Rerun, RerunDecision};
use flow_store_api::{HoldReason, HoldState};

pub(super) fn cases<B: Backend>() -> Vec<Case<B>> {
    vec![
        (
            "linked_rerun_resumes_failed_work_and_binds_retained_successes",
            resume_failed,
        ),
        ("rerun_selection_closures_dry_run_and_refusals", selection),
        (
            "changed_declarations_re_execute_with_compatible_and_incompatible_contracts",
            changed_declarations,
        ),
        (
            "missing_retained_output_blocks_or_expands_the_selection",
            missing_output,
        ),
        (
            "rerun_refuses_live_held_and_once_work_and_keeps_the_hold",
            uncertain_work,
        ),
        ("rerun_of_a_linked_run_binds_the_original_receipt", chained),
        (
            "crash_during_rerun_submission_keeps_the_first_decision",
            rerun_crash,
        ),
        (
            "restore_validates_inactive_and_activates_a_new_incarnation",
            restore_activation,
        ),
        (
            "restore_refuses_damaged_references_and_absolute_cutoffs",
            restore_refusals,
        ),
        (
            "crash_during_restore_activation_is_resolved_by_reading_the_deployment",
            restore_crash,
        ),
    ]
}

fn data(name: &str, predecessors: &[&str]) -> TaskSpec {
    let mut spec = task(name);
    spec.after = predecessors
        .iter()
        .map(|p| EdgeSpec {
            predecessor: (*p).into(),
            kind: EdgeKind::Data,
            slot: Some("return".into()),
            parameter: Some((*p).into()),
            optional: false,
            binding: 0,
        })
        .collect();
    spec.after.sort_by(|a, b| a.predecessor.cmp(&b.predecessor));
    spec
}

/// A -> B -> C and an independent D, as R32-S01.
fn diamond() -> PlanSpec {
    plan_of(vec![
        task("a"),
        data("b", &["a"]),
        data("c", &["b"]),
        task("d"),
    ])
}

fn rerun(parent: &str, seeds: &[&str], downstream: bool, upstream: bool) -> Rerun {
    Rerun {
        parent: parent.into(),
        seeds: seeds.iter().map(|s| (*s).into()).collect(),
        downstream,
        upstream,
        partitions: None,
    }
}

fn actions(decision: &RerunDecision) -> Vec<(&str, Action, Reason)> {
    decision
        .tasks
        .iter()
        .map(|t| (t.task.as_str(), t.action, t.reason))
        .collect()
}

fn codes<T: std::fmt::Debug>(result: Result<T>) -> Vec<(&'static str, Option<String>)> {
    match result {
        Err(Error::Invalid(found)) => found.into_iter().map(|d| (d.code, d.task)).collect(),
        other => panic!("expected diagnostics, got {other:?}"),
    }
}

/// Run every ready task of `run` with `outcome` deciding success, until
/// nothing is claimable. Commits are `<prefix>-<task>`.
fn run_out<S: Store>(
    e: &mut Engine<S>,
    worker: &str,
    run: &Submitted,
    prefix: &str,
    fails: &[&str],
) -> Vec<Admission> {
    let mut admitted = Vec::new();
    loop {
        drain(e);
        let Some(next) = e.claim(worker, &Selector::default(), LEASE).unwrap() else {
            break;
        };
        assert_eq!(next.invocation.id.run, run.run, "only this run has work");
        let task = next.invocation.id.task.clone();
        let commit = format!("{prefix}-{task}");
        if fails.contains(&task.as_str()) {
            e.complete(&fail(&next, &commit, "boom")).unwrap();
        } else {
            e.complete(&succeed(&next, &commit)).unwrap();
        }
        admitted.push(next);
    }
    admitted
}

fn diagnosed<T: std::fmt::Debug>(result: Result<T>, code: &str) {
    match result {
        Err(Error::Invalid(found)) => assert_eq!(found[0].code, code),
        other => panic!("expected {code}, got {other:?}"),
    }
}

fn states<S: Store>(e: &mut Engine<S>, run: &Submitted) -> Vec<(String, InvocationState)> {
    e.run_page(&run.run, None, 100)
        .unwrap()
        .tasks
        .into_iter()
        .map(|(row, _)| (row.id.task, row.state))
        .collect()
}

fn named(pairs: &[(&str, InvocationState)]) -> Vec<(String, InvocationState)> {
    pairs.iter().map(|(t, s)| ((*t).into(), *s)).collect()
}

fn resume_failed<B: Backend>(h: &mut Harness<B>) {
    use InvocationState as S;
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    let plan = diamond();
    let parent = e.submit(&plan, &request("parent")).unwrap();
    run_out(&mut e, &worker, &parent, "p", &["b"]);
    let history = states(&mut e, &parent);
    assert_eq!(
        history,
        named(&[
            ("a", S::Succeeded),
            ("b", S::Failed),
            ("c", S::UpstreamFailed),
            ("d", S::Succeeded),
        ])
    );
    let events_before = e.events(1000).unwrap().len();

    // Resume: B and its dependants; A and D are reused, not rerun.
    let selection = rerun("parent", &["b"], true, false);
    let preview = e.preview_rerun(&plan, &selection).unwrap();
    let (linked, decision) = e.rerun(&plan, &request("resume"), &selection).unwrap();
    assert_eq!(decision, preview, "a dry run decides what the rerun does");
    assert!(!linked.replayed);
    assert_eq!(
        actions(&decision),
        vec![
            ("a", Action::Bind, Reason::Reused),
            ("b", Action::Run, Reason::Selected),
            ("c", Action::Run, Reason::Downstream),
            ("d", Action::Bind, Reason::Reused),
        ]
    );
    assert_eq!(decision.task("a").unwrap().commit.as_deref(), Some("p-a"));
    assert_eq!(
        decision.task("a").unwrap().source_run.as_deref(),
        Some("parent")
    );
    assert_eq!(
        states(&mut e, &linked),
        named(&[
            ("a", S::Succeeded),
            ("b", S::Ready),
            ("c", S::Waiting),
            ("d", S::Succeeded),
        ])
    );
    let bound = e.binding("resume", "a").unwrap().unwrap();
    assert_eq!(
        (bound.source_run.as_str(), bound.commit.as_str()),
        ("parent", "p-a")
    );
    assert!(e.binding("resume", "b").unwrap().is_none());
    let (link, stored) = e.run_link("resume").unwrap().unwrap();
    assert_eq!((link.parent.as_str(), &stored), ("parent", &decision));
    assert!(e.run_link("parent").unwrap().is_none());

    // B consumes the exact retained A receipt; C the new B.
    let admitted = run_out(&mut e, &worker, &linked, "r", &[]);
    let tasks: Vec<&str> = admitted
        .iter()
        .map(|a| a.invocation.id.task.as_str())
        .collect();
    assert_eq!(tasks, ["b", "c"], "only the selection executes");
    let a_receipt = e.lookup("p-a").unwrap().unwrap();
    assert_eq!(
        admitted[0].inputs[0].evidence,
        Some(PredecessorEvidence {
            task: "a".into(),
            commit: "p-a".into(),
            outcome: a_receipt.completion.outcome,
        })
    );
    assert_eq!(
        admitted[1].inputs[0].evidence.as_ref().unwrap().commit,
        "r-b"
    );
    assert_eq!(e.outputs("p-a").unwrap()[0].digest, blob_digest(b"null"));
    assert_eq!(
        states(&mut e, &linked),
        named(&[
            ("a", S::Succeeded),
            ("b", S::Succeeded),
            ("c", S::Succeeded),
            ("d", S::Succeeded),
        ])
    );
    // The parent's history is immutable.
    assert_eq!(states(&mut e, &parent), history);
    let events = e.events(1000).unwrap();
    assert!(
        events[..events_before]
            .iter()
            .all(|event| event.run == "parent")
    );
    assert!(
        events
            .iter()
            .all(|event| event.run != "resume" || matches!(event.task.as_str(), "b" | "c"))
    );

    // Idempotent by key and request; anything else under the key conflicts.
    let (again, same) = e.rerun(&plan, &request("resume"), &selection).unwrap();
    assert!(again.replayed);
    assert_eq!(same, decision);
    rejected(
        e.rerun(
            &plan,
            &request("resume"),
            &rerun("parent", &["c"], true, false),
        ),
        Rejection::Conflict,
    );
    rejected(e.submit(&plan, &request("resume")), Rejection::Conflict);
    // A run is never its own parent, and an existing plain run never
    // becomes linked.
    rejected(
        e.rerun(&plan, &request("parent"), &selection),
        Rejection::Invalid,
    );
    rejected(
        e.rerun(
            &plan,
            &request("parent"),
            &rerun("resume", &["b"], false, false),
        ),
        Rejection::Conflict,
    );
}

fn selection<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    let plan = diamond();
    let done = e.submit(&plan, &request("done")).unwrap();
    run_out(&mut e, &worker, &done, "d", &[]);

    // Selected only: dependants not re-executed are not reused either,
    // because their input would no longer be the one they consumed.
    let only = e
        .preview_rerun(&plan, &rerun("done", &["b"], false, false))
        .unwrap();
    assert_eq!(
        actions(&only),
        vec![
            ("a", Action::Bind, Reason::Reused),
            ("b", Action::Run, Reason::Selected),
            ("c", Action::Skip, Reason::NotSelected),
            ("d", Action::Bind, Reason::Reused),
        ]
    );
    let (selected_only, _) = e
        .rerun(
            &plan,
            &request("only-b"),
            &rerun("done", &["b"], false, false),
        )
        .unwrap();
    let c = row(&mut e, &id(&selected_only, "c"));
    assert_eq!(c.state, InvocationState::Skipped);
    assert_eq!(c.failure.as_deref(), Some(link::NOT_SELECTED));
    assert_eq!(
        run_out(&mut e, &worker, &selected_only, "o", &[])
            .iter()
            .map(|a| a.invocation.id.task.clone())
            .collect::<Vec<_>>(),
        ["b"]
    );

    // Arbitrary node with downstream.
    let from_a = e
        .preview_rerun(&plan, &rerun("done", &["a"], true, false))
        .unwrap();
    assert_eq!(from_a.count(Action::Run), 3);
    assert_eq!(from_a.task("d").unwrap().action, Action::Bind);

    // Required upstream: a parent with B failed, select C.
    let failed = e.submit(&plan, &request("failed")).unwrap();
    run_out(&mut e, &worker, &failed, "f", &["b"]);
    assert_eq!(
        codes(e.preview_rerun(&plan, &rerun("failed", &["c"], false, false))),
        vec![("RERUN_MISSING_PREREQUISITE", Some("c".to_owned()))]
    );
    let expanded = e
        .preview_rerun(&plan, &rerun("failed", &["c"], false, true))
        .unwrap();
    assert_eq!(
        actions(&expanded),
        vec![
            ("a", Action::Bind, Reason::Reused),
            ("b", Action::Run, Reason::Upstream),
            ("c", Action::Run, Reason::Selected),
            ("d", Action::Bind, Reason::Reused),
        ]
    );
    // A dry run writes nothing.
    assert!(e.run_summary("never-written").unwrap().is_none());
    assert_eq!(e.runs(None, 100).unwrap().len(), 3);

    assert_eq!(
        codes(e.preview_rerun(&plan, &rerun("done", &[], false, false))),
        vec![("RERUN_EMPTY_SELECTION", None)]
    );
    assert_eq!(
        codes(e.preview_rerun(&plan, &rerun("done", &["zz"], false, false))),
        vec![("RERUN_UNKNOWN_TASK", Some("zz".to_owned()))]
    );
    assert_eq!(
        codes(e.preview_rerun(&plan, &rerun("absent", &["a"], false, false))),
        vec![("RERUN_UNKNOWN_PARENT", None)]
    );
    assert_eq!(
        codes(e.rerun(
            &plan,
            &request("refused"),
            &rerun("absent", &["a"], false, false)
        )),
        vec![("RERUN_UNKNOWN_PARENT", None)]
    );
    assert!(e.run_summary("refused").unwrap().is_none());
}

fn changed_declarations<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    let plan = diamond();
    let parent = e.submit(&plan, &request("parent")).unwrap();
    run_out(&mut e, &worker, &parent, "p", &[]);

    // A code fix in B with a compatible output contract: B and its
    // dependants recompute even unselected; A is reused.
    let mut fixed = plan.clone();
    fixed.tasks[1].definition = blob_digest(b"b, fixed");
    let compatible = e
        .preview_rerun(&fixed, &rerun("parent", &["d"], false, false))
        .unwrap();
    assert_eq!(
        actions(&compatible),
        vec![
            ("a", Action::Bind, Reason::Reused),
            ("b", Action::Run, Reason::Changed),
            ("c", Action::Run, Reason::DependsOnChanged),
            ("d", Action::Run, Reason::Selected),
        ]
    );

    // An incompatible output contract: B's new outputs follow the new
    // contract and C reads them, never the parent's.
    let mut incompatible = plan.clone();
    incompatible.tasks[1].definition = blob_digest(b"b, new contract");
    incompatible.tasks[1].outputs[0].codec_contract = blob_digest(b"codec/2");
    let (linked, decision) = e
        .rerun(
            &incompatible,
            &request("fixed"),
            &rerun("parent", &["c"], false, false),
        )
        .unwrap();
    assert_eq!(
        actions(&decision),
        vec![
            ("a", Action::Bind, Reason::Reused),
            ("b", Action::Run, Reason::Changed),
            ("c", Action::Run, Reason::Selected),
            ("d", Action::Bind, Reason::Reused),
        ]
    );
    assert_ne!(linked.revision, parent.revision);
    let b = admit(&mut e, &worker, &id(&linked, "b"));
    assert_eq!(b.outputs[0].codec_contract, blob_digest(b"codec/2"));
    // The old contract is refused for the new revision.
    rejected(
        e.complete(&succeed(&b, "old-contract")),
        Rejection::Conflict,
    );
    let mut new = succeed(&b, "n-b");
    new.outputs[0].codec_contract = blob_digest(b"codec/2");
    e.complete(&new).unwrap();
    drain(&mut e);
    let c = admit(&mut e, &worker, &id(&linked, "c"));
    assert_eq!(c.inputs[0].evidence.as_ref().unwrap().commit, "n-b");
    e.complete(&succeed(&c, "n-c")).unwrap();

    // A changed edge set is a changed declaration too.
    let mut rewired = plan.clone();
    rewired.tasks[3] = data("d", &["a"]);
    let decision = e
        .preview_rerun(&rewired, &rerun("parent", &["c"], false, false))
        .unwrap();
    assert_eq!(decision.task("d").unwrap().reason, Reason::Changed);
}

fn missing_output<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    let plan = diamond();
    let parent = e.submit(&plan, &request("parent")).unwrap();
    run_out(&mut e, &worker, &parent, "p", &[]);
    // A's retained output is lost: a selection of B blocks with a missing
    // prerequisite, or expands to re-execute A when upstream is approved.
    h.lose_outputs("p-a");
    let mut e = h.engine();
    assert_eq!(
        codes(e.rerun(
            &plan,
            &request("blocked"),
            &rerun("parent", &["b"], true, false)
        )),
        vec![("RERUN_MISSING_PREREQUISITE", Some("b".to_owned()))]
    );
    assert!(e.run_summary("blocked").unwrap().is_none());
    let (linked, decision) = e
        .rerun(
            &plan,
            &request("expanded"),
            &rerun("parent", &["b"], true, true),
        )
        .unwrap();
    assert_eq!(
        actions(&decision),
        vec![
            ("a", Action::Run, Reason::Upstream),
            ("b", Action::Run, Reason::Selected),
            ("c", Action::Run, Reason::Downstream),
            ("d", Action::Bind, Reason::Reused),
        ]
    );
    let ran = run_out(&mut e, &worker, &linked, "x", &[]);
    assert_eq!(ran.len(), 3);
}

fn uncertain_work<B: Backend>(h: &mut Harness<B>) {
    use super::protected::{asset, scoped};
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    let plan = plan_of(vec![
        task("done"),
        task("failed"),
        scoped("held", vec![asset("target", None)], false),
        task("live"),
        scoped("once", vec![asset("once-target", None)], true),
    ]);
    let parent = e.submit(&plan, &request("parent")).unwrap();
    for name in ["done", "once"] {
        let admitted = admit(&mut e, &worker, &id(&parent, name));
        e.complete(&succeed(&admitted, &format!("p-{name}")))
            .unwrap();
    }
    let failed = admit(&mut e, &worker, &id(&parent, "failed"));
    e.complete(&fail(&failed, "p-failed", "boom")).unwrap();
    e.claim(&worker, &Selector::only(&id(&parent, "held")), 1_000)
        .unwrap()
        .unwrap();
    h.controls.advance(1_000 + SLACK);
    assert_eq!(
        e.recover_expired(&id(&parent, "held")).unwrap(),
        Recovery::Held
    );
    let live = admit(&mut e, &worker, &id(&parent, "live"));

    // Held and live parent work has no decided outcome; an admitted
    // once-only target is never repeated by a rerun.
    for (seed, code) in [
        ("held", "RERUN_UNCERTAIN"),
        ("live", "RERUN_UNCERTAIN"),
        ("once", "RERUN_ONCE_ONLY"),
    ] {
        assert_eq!(
            codes(e.rerun(
                &plan,
                &request("refused"),
                &rerun("parent", &[seed], false, false)
            )),
            vec![(code, Some(seed.to_owned()))]
        );
    }
    // A rerun of other work of a run with a held task leaves the hold.
    let (linked, decision) = e
        .rerun(
            &plan,
            &request("other"),
            &rerun("parent", &["failed"], false, false),
        )
        .unwrap();
    assert_eq!(
        actions(&decision),
        vec![
            ("done", Action::Bind, Reason::Reused),
            ("failed", Action::Run, Reason::Selected),
            ("held", Action::Skip, Reason::NotSelected),
            ("live", Action::Skip, Reason::NotSelected),
            ("once", Action::Bind, Reason::Reused),
        ]
    );
    let ran = run_out(&mut e, &worker, &linked, "o", &[]);
    assert_eq!(ran.len(), 1);
    let holds = e.holds(None, 10).unwrap();
    assert_eq!(holds.len(), 1);
    assert_eq!(
        (
            holds[0].run.as_str(),
            holds[0].task.as_str(),
            holds[0].state
        ),
        ("parent", "held", HoldState::Open)
    );
    assert_eq!(holds[0].reason, HoldReason::PriorDispatchUnresolved);
    assert_eq!(state(&mut e, &id(&parent, "held")), InvocationState::Held);
    // The old live result is still accepted into the parent afterwards.
    e.complete(&succeed(&live, "p-live")).unwrap();
    assert_eq!(
        state(&mut e, &id(&parent, "live")),
        InvocationState::Succeeded
    );
    assert_eq!(
        state(&mut e, &id(&linked, "live")),
        InvocationState::Skipped
    );
}

fn chained<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    let plan = diamond();
    let parent = e.submit(&plan, &request("parent")).unwrap();
    run_out(&mut e, &worker, &parent, "p", &["c"]);
    let (first, _) = e
        .rerun(
            &plan,
            &request("first"),
            &rerun("parent", &["c"], false, false),
        )
        .unwrap();
    run_out(&mut e, &worker, &first, "f", &["c"]);
    let (second, decision) = e
        .rerun(
            &plan,
            &request("second"),
            &rerun("first", &["c"], false, false),
        )
        .unwrap();
    let b = decision.task("b").unwrap();
    assert_eq!(
        (b.source_run.as_deref(), b.commit.as_deref()),
        (Some("parent"), Some("p-b"))
    );
    let ran = run_out(&mut e, &worker, &second, "s", &[]);
    assert_eq!(ran.len(), 1);
    assert_eq!(ran[0].inputs[0].evidence.as_ref().unwrap().commit, "p-b");
}

fn rerun_crash<B: Backend>(h: &mut Harness<B>) {
    let limits = Limits {
        submit_page: 1,
        ..Limits::default()
    };
    let mut e = h.engine_with(limits.clone());
    let worker = e.register_worker("worker", "host").unwrap();
    let plan = diamond();
    let parent = e.submit(&plan, &request("parent")).unwrap();
    for name in ["a", "b"] {
        drain(&mut e);
        let admitted = admit(&mut e, &worker, &id(&parent, name));
        let commit = format!("p-{name}");
        if name == "b" {
            e.complete(&fail(&admitted, &commit, "boom")).unwrap();
        } else {
            e.complete(&succeed(&admitted, &commit)).unwrap();
        }
    }
    drain(&mut e);
    // D is still running in the parent when the rerun is decided.
    let d = admit(&mut e, &worker, &id(&parent, "d"));
    let selection = rerun("parent", &["b"], true, false);

    // The first page's commit is lost: nothing was written, and a retry
    // decides afresh.
    h.controls.fail_next_commit(CommitFault::CommitLost);
    assert!(matches!(
        e.rerun(&plan, &request("lost"), &selection),
        Err(Error::CommitUnknown)
    ));
    assert!(e.run_summary("lost").unwrap().is_none());

    // The first page commits and its acknowledgement is lost.
    h.controls
        .fail_next_commit(CommitFault::AcknowledgementLost);
    assert!(matches!(
        e.rerun(&plan, &request("acked"), &selection),
        Err(Error::CommitUnknown)
    ));
    let partial = e.run_summary("acked").unwrap().unwrap();
    assert!(!partial.run.sealed);
    assert!(e.run_link("acked").unwrap().is_some());
    // D completes in the parent before the submission continues. The
    // continuation uses the stored decision: D stays skipped, not bound.
    e.complete(&succeed(&d, "p-d")).unwrap();
    let mut resumed = h.engine_with(limits);
    let (done, decision) = resumed.rerun(&plan, &request("acked"), &selection).unwrap();
    assert!(!done.replayed);
    assert_eq!(decision.task("d").unwrap().action, Action::Skip);
    assert_eq!(
        state(&mut resumed, &id(&done, "d")),
        InvocationState::Skipped
    );
    let ran = run_out(&mut resumed, &worker, &done, "r", &[]);
    assert_eq!(ran.len(), 2);
    // A rerun decided now binds the success D has since.
    let (late, late_decision) = resumed.rerun(&plan, &request("late"), &selection).unwrap();
    assert_eq!(late_decision.task("d").unwrap().action, Action::Bind);
    assert_eq!(states(&mut resumed, &late).len(), 4);
    let ran = run_out(&mut resumed, &worker, &late, "l", &[]);
    assert_eq!(ran.len(), 2);
}

fn restore_activation<B: Backend>(h: &mut Harness<B>) {
    use super::protected::{asset, scoped};
    let mut e = h.engine();
    let worker = e.register_worker("old-worker", "host").unwrap();
    let mut safe = task("safe");
    safe.loss_policy = LossPolicy::RetrySafe;
    let plan = plan_of(vec![
        task("done"),
        scoped("held", vec![asset("held-target", None)], false),
        scoped("once", vec![asset("once-target", None)], true),
        safe,
        task("waiting"),
    ]);
    let run = e.submit(&plan, &request("run")).unwrap();
    let done = admit(&mut e, &worker, &id(&run, "done"));
    e.complete(&succeed(&done, "c-done")).unwrap();
    e.claim(&worker, &Selector::only(&id(&run, "held")), 1_000)
        .unwrap()
        .unwrap();
    h.controls.advance(1_000 + SLACK);
    assert_eq!(
        e.recover_expired(&id(&run, "held")).unwrap(),
        Recovery::Held
    );
    // In flight when the copy is taken.
    let once = admit(&mut e, &worker, &id(&run, "once"));
    let safe = admit(&mut e, &worker, &id(&run, "safe"));
    let source_incarnation = e.deployment().incarnation.clone();
    e.deactivate().unwrap();

    let mut copy = h.restore_copy();
    let mut restored = copy.engine();
    assert_eq!(restored.deployment().incarnation, source_incarnation);
    // Inactive: no write, no admission, until activated.
    rejected(
        restored.register_worker("early", "host"),
        Rejection::Inactive,
    );
    rejected(
        restored.claim(&worker, &Selector::default(), LEASE),
        Rejection::Inactive,
    );
    let report = restored.validate_restore().unwrap();
    assert_eq!(
        (
            report.active,
            report.runs,
            report.invocations,
            report.open_holds
        ),
        (false, 1, 5, 1)
    );
    assert!(report.problems.is_empty() && report.cutoffs.is_empty());
    assert_eq!(report.incarnation, source_incarnation);
    // An earlier handle on the copy stays fenced after activation.
    let mut stale_handle = copy.engine();
    let activated = restored.activate_restored().unwrap();
    assert!(activated.active);
    assert_ne!(activated.incarnation, source_incarnation);
    assert_eq!(restored.deployment().incarnation, activated.incarnation);
    let mut recovered = activated.recovered.clone();
    recovered.sort_by(|a, b| a.0.task.cmp(&b.0.task));
    assert_eq!(
        recovered,
        vec![
            (id(&run, "once"), Recovery::Held),
            (id(&run, "safe"), Recovery::Ready),
        ]
    );
    // Old fences, old workers and old handles are never presented again.
    rejected(
        restored.complete(&succeed(&once, "late-once")),
        Rejection::Stale,
    );
    rejected(
        restored.complete(&succeed(&safe, "late-safe")),
        Rejection::Stale,
    );
    rejected(restored.renew(&safe.fence, LEASE), Rejection::Stale);
    assert!(
        restored
            .claim(&worker, &Selector::default(), LEASE)
            .is_err_and(|error| matches!(error, Error::Rejected(_) | Error::Refused(_)))
    );
    rejected(stale_handle.register_worker("w", "h"), Rejection::Inactive);
    rejected(stale_handle.validate_restore(), Rejection::Stale);
    // Holds and the once admission carried over; nothing reran them.
    let mut holds = restored.holds(None, 10).unwrap();
    holds.sort_by(|a, b| a.task.cmp(&b.task));
    assert_eq!(
        holds
            .iter()
            .map(|h| (h.task.as_str(), h.state))
            .collect::<Vec<_>>(),
        vec![("held", HoldState::Open), ("once", HoldState::Open)]
    );
    let fresh = restored.register_worker("new-worker", "host").unwrap();
    for name in ["held", "once"] {
        assert!(claim(&mut restored, &fresh, &id(&run, name)).is_none());
    }
    let again = admit(&mut restored, &fresh, &id(&run, "safe"));
    assert_eq!(again.fence.deployment.incarnation, activated.incarnation);
    assert_eq!(again.fence.epoch, safe.fence.epoch + 1);
    restored.complete(&succeed(&again, "c-safe")).unwrap();
    let waiting = admit(&mut restored, &fresh, &id(&run, "waiting"));
    restored.complete(&succeed(&waiting, "c-waiting")).unwrap();
    diagnosed(restored.activate_restored(), "RESTORE_ACTIVE");
    diagnosed(restored.validate_restore(), "RESTORE_ACTIVE");

    // The source is untouched and still inactive.
    let mut source = h.engine();
    assert_eq!(source.deployment().incarnation, source_incarnation);
    rejected(source.register_worker("w", "h"), Rejection::Inactive);
    assert_eq!(
        state(&mut source, &id(&run, "safe")),
        InvocationState::Running
    );
}

fn restore_refusals<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    let mut cutoff = task("cutoff");
    cutoff.deadline_at_ms = Some(e.now_ms().unwrap() + 10 * DELAY);
    let plan = plan_of(vec![task("a"), data("b", &["a"]), cutoff]);
    let run = e.submit(&plan, &request("run")).unwrap();
    let a = admit(&mut e, &worker, &id(&run, "a"));
    e.complete(&succeed(&a, "c-a")).unwrap();
    // Validation of an active deployment is refused.
    diagnosed(e.validate_restore(), "RESTORE_ACTIVE");
    e.deactivate().unwrap();
    let mut copy = h.restore_copy();
    copy.lose_outputs("c-a");
    let mut restored = copy.engine();
    let report = restored.validate_restore().unwrap();
    assert_eq!(report.cutoffs, vec![id(&run, "cutoff")]);
    assert_eq!(report.problems.len(), 1, "{:?}", report.problems);
    assert!(report.problems[0].contains("run/a"));
    let mut found: Vec<&str> = match restored.activate_restored() {
        Err(Error::Invalid(found)) => found.iter().map(|d| d.code).collect(),
        other => panic!("expected refusal, got {other:?}"),
    };
    found.sort();
    assert_eq!(found, ["RESTORE_ABSOLUTE_CUTOFF", "RESTORE_REFERENCE"]);
    // Refused activation wrote nothing.
    let mut again = copy.engine();
    assert_eq!(again.deployment().incarnation, report.incarnation);
    rejected(again.register_worker("w", "h"), Rejection::Inactive);
}

fn restore_crash<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    let mut safe = task("safe");
    safe.loss_policy = LossPolicy::RetrySafe;
    let run = e
        .submit(&plan_of(vec![safe, task("unsafe")]), &request("run"))
        .unwrap();
    let lost_safe = admit(&mut e, &worker, &id(&run, "safe"));
    admit(&mut e, &worker, &id(&run, "unsafe"));
    let source = e.deployment().incarnation.clone();
    e.deactivate().unwrap();
    let mut copy = h.restore_copy();

    // The activation's commit is lost: nothing changed; a retry activates.
    let mut restored = copy.engine();
    copy.controls.fail_next_commit(CommitFault::CommitLost);
    assert!(matches!(
        restored.activate_restored(),
        Err(Error::CommitUnknown)
    ));
    let mut reopened = copy.engine();
    assert_eq!(reopened.deployment().incarnation, source);
    rejected(reopened.register_worker("w", "h"), Rejection::Inactive);
    assert_eq!(
        state(&mut reopened, &id(&run, "safe")),
        InvocationState::Running
    );

    // The commit lands and its acknowledgement is lost: reading the
    // deployment shows the new incarnation, with recovery in the same commit.
    copy.controls
        .fail_next_commit(CommitFault::AcknowledgementLost);
    assert!(matches!(
        reopened.activate_restored(),
        Err(Error::CommitUnknown)
    ));
    let mut after = copy.engine();
    let incarnation = after.deployment().incarnation.clone();
    assert_ne!(incarnation, source);
    assert_eq!(state(&mut after, &id(&run, "safe")), InvocationState::Ready);
    assert_eq!(
        state(&mut after, &id(&run, "unsafe")),
        InvocationState::Held
    );
    // A repeated activation is refused, not applied twice.
    diagnosed(after.activate_restored(), "RESTORE_ACTIVE");
    rejected(reopened.activate_restored(), Rejection::Stale);
    assert_eq!(copy.engine().deployment().incarnation, incarnation);
    rejected(
        after.complete(&succeed(&lost_safe, "late")),
        Rejection::Stale,
    );
    let fresh = after.register_worker("fresh", "host").unwrap();
    let again = admit(&mut after, &fresh, &id(&run, "safe"));
    after.complete(&succeed(&again, "c-safe")).unwrap();
}
