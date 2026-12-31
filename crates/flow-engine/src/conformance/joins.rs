//! Wide joins on every backend: readiness is incremental.
//!
//! A waiting task keeps [`PredecessorCounts`] on its row, moved by one edge
//! when a predecessor's outcome changes, so a completion reads one edge of
//! each waiting successor however many predecessors that successor has.
//! The cases assert on behaviour and on
//! [`Controls::dependent_edge_reads`], the edges the readiness loads
//! return: a run whose join has N predecessors reads N of them over the
//! whole run, never N per completion.

use super::*;
use crate::link::{Action, Rerun};

pub(super) fn cases<B: Backend>() -> Vec<Case<B>> {
    vec![
        (
            "a_join_at_the_edge_bound_runs_end_to_end_reading_one_edge_per_completion",
            edge_bound,
        ),
        (
            "every_trigger_rule_decides_from_counts_at_width_inline_and_by_propagation",
            rules_at_width,
        ),
        (
            "a_restored_copy_of_a_half_settled_wide_join_validates_and_finishes",
            restored_width,
        ),
        (
            "reconcile_recounts_a_wide_join_once_and_a_late_propagation_counts_nothing_twice",
            reconcile_at_width,
        ),
        (
            "a_linked_rerun_of_a_wide_join_counts_its_bound_predecessors_at_submission",
            rerun_at_width,
        ),
    ]
}

/// The width of the rule, restore, reconcile and rerun cases.
const WIDTH: usize = 1_000;

fn roots(width: usize) -> Vec<String> {
    (0..width).map(|at| format!("r{at:05}")).collect()
}

/// `roots` and a join after all of them, the first `inputs` bound as data
/// inputs. Joins are named so that they sort before every root.
fn wide_join_plan(roots: &[String], inputs: usize) -> PlanSpec {
    let names: Vec<&str> = roots.iter().map(String::as_str).collect();
    let mut tasks: Vec<TaskSpec> = names.iter().map(|name| task(name)).collect();
    let mut join = after("join", TriggerRule::AllSuccess, &names);
    for (at, edge) in join.after.iter_mut().take(inputs).enumerate() {
        edge.kind = EdgeKind::Data;
        edge.slot = Some("return".into());
        edge.parameter = Some(format!("x{at}"));
    }
    tasks.push(join);
    plan_of(tasks)
}

/// The states of the first `count` tasks of `run` in task order: its joins,
/// read without the predecessors an `explain` of a join would load.
fn first_states<S: Store>(
    e: &mut Engine<S>,
    run: &Submitted,
    count: u32,
) -> Vec<(String, InvocationState)> {
    e.run_page(&run.run, None, count)
        .unwrap()
        .tasks
        .into_iter()
        .map(|(row, _)| (row.id.task, row.state))
        .collect()
}

fn join_state<S: Store>(e: &mut Engine<S>, run: &Submitted) -> InvocationState {
    let states = first_states(e, run, 1);
    assert_eq!(states[0].0, "join");
    states[0].1
}

/// A join with exactly `max_edges_per_task` predecessors, every one a data
/// input, runs end to end: it stays waiting until its last predecessor
/// succeeds, becomes ready then, is admitted once with every input pinned
/// to its producer's success, and the whole run reads one dependant edge per
/// predecessor completion. One edge more is refused at submission with
/// nothing written.
fn edge_bound<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let edges = Limits::default().max_edges_per_task;
    assert_eq!(edges, plan::MAX_EDGES_PER_TASK);
    let over = roots(edges + 1);
    match e.submit(&wide_join_plan(&over, edges), &request("over-the-bound")) {
        Err(Error::Invalid(found)) => assert_eq!(found[0].code, "LIMIT_EXCEEDED"),
        other => panic!("{other:?}"),
    }
    assert!(e.runs(None, 10).unwrap().is_empty());
    let names = roots(edges);
    let run = e
        .submit(&wide_join_plan(&names, edges), &request("at-the-bound"))
        .unwrap();
    let worker = e.register_worker("worker", "host").unwrap();
    let before = h.controls.dependent_edge_reads();
    for (at, name) in names.iter().enumerate() {
        if at % 1_000 == 0 {
            assert_eq!(join_state(&mut e, &run), InvocationState::Waiting);
        }
        let admission = admit(&mut e, &worker, &id(&run, name));
        e.complete(&succeed(&admission, name)).unwrap();
    }
    assert_eq!(
        h.controls.dependent_edge_reads() - before,
        edges as u64,
        "one edge of the join per completion"
    );
    // Within the fan-out bound nothing was left to propagate.
    assert!(!e.propagate(1).unwrap());
    assert_eq!(join_state(&mut e, &run), InvocationState::Ready);
    let admitted = admit(&mut e, &worker, &id(&run, "join"));
    assert_eq!(admitted.inputs.len(), edges);
    for input in &admitted.inputs {
        assert_eq!(input.edge.kind, EdgeKind::Data);
        assert_eq!(input.state, InvocationState::Succeeded);
        let evidence = input.evidence.as_ref().unwrap();
        assert_eq!(evidence.commit, input.edge.predecessor);
    }
    assert!(claim(&mut e, &worker, &id(&run, "join")).is_none());
    e.complete(&succeed(&admitted, "join")).unwrap();
    assert_eq!(join_state(&mut e, &run), InvocationState::Succeeded);
    let summary = e.run_summary(&run.run).unwrap().unwrap();
    assert_eq!(
        summary.states,
        vec![(InvocationState::Succeeded, edges as i64 + 1)]
    );
}

/// One join per trigger rule over the same `WIDTH` roots, named to sort
/// first. `r00001` fails once with budget left (no outcome yet), `r00002`
/// fails for good, every other root succeeds.
fn rule_plan(names: &[String]) -> PlanSpec {
    let refs: Vec<&str> = names.iter().map(String::as_str).collect();
    let mut tasks: Vec<TaskSpec> = refs.iter().map(|name| task(name)).collect();
    tasks[1].retry = Some(RetryPolicy::fixed(1, DELAY as u64));
    for (join, rule) in RULES {
        tasks.push(after(join, rule, &refs));
    }
    plan_of(tasks)
}

const RULES: [(&str, TriggerRule); 7] = [
    ("j-all-done", TriggerRule::AllDone),
    ("j-all-success", TriggerRule::AllSuccess),
    ("j-none-failed", TriggerRule::NoneFailed),
    (
        "j-none-failed-min-one",
        TriggerRule::NoneFailedMinOneSuccess,
    ),
    ("j-on-failure", TriggerRule::OnFailure),
    ("j-on-success", TriggerRule::OnSuccess),
    ("j-one-success", TriggerRule::OneSuccess),
];

fn rule_states<S: Store>(e: &mut Engine<S>, run: &Submitted) -> Vec<InvocationState> {
    let states = first_states(e, run, RULES.len() as u32);
    let names: Vec<&str> = states.iter().map(|(task, _)| task.as_str()).collect();
    let expected: Vec<&str> = RULES.iter().map(|(join, _)| *join).collect();
    assert_eq!(names, expected);
    states.into_iter().map(|(_, state)| state).collect()
}

/// Drive the rule plan to its end with `e`, asserting each join's state at
/// every decision point. Returns the dependant edges read on the way.
fn run_rules<B: Backend>(h: &mut Harness<B>, limits: Limits, key: &str) -> u64 {
    use InvocationState::{Ready as R, Skipped as K, UpstreamFailed as U, Waiting as W};
    let mut e = h.engine_with(limits);
    let names = roots(WIDTH);
    let run = e.submit(&rule_plan(&names), &request(key)).unwrap();
    let worker = e.register_worker("worker", "host").unwrap();
    let before = h.controls.dependent_edge_reads();
    let complete = |e: &mut E<B>, name: &str, failed: bool| {
        let admission = admit(e, &worker, &id(&run, name));
        let commit = format!("{key}-{name}-{}", admission.retries_used);
        if failed {
            e.complete(&fail(&admission, &commit, "boom")).unwrap();
        } else {
            e.complete(&succeed(&admission, &commit)).unwrap();
        }
        drain(e);
    };
    // [all_done, all_success, none_failed, none_failed_min_one, on_failure,
    //  on_success, one_success]
    assert_eq!(rule_states(&mut e, &run), [W; 7]);
    complete(&mut e, &names[0], false);
    assert_eq!(rule_states(&mut e, &run), [W, W, W, W, W, W, R]);
    // A failure with retry budget left is no outcome: nothing moves.
    complete(&mut e, &names[1], true);
    assert_eq!(rule_states(&mut e, &run), [W, W, W, W, W, W, R]);
    // The first final failure settles every rule it decides at once.
    complete(&mut e, &names[2], true);
    assert_eq!(rule_states(&mut e, &run), [W, U, U, U, W, W, R]);
    for name in &names[3..] {
        complete(&mut e, name, false);
    }
    // The retried root is the last open predecessor of the rest.
    assert_eq!(rule_states(&mut e, &run), [W, U, U, U, W, W, R]);
    let now = e.now_ms().unwrap();
    let retry = row(&mut e, &id(&run, &names[1])).not_before_ms;
    h.controls.advance(retry - now + 1);
    complete(&mut e, &names[1], false);
    assert_eq!(rule_states(&mut e, &run), [R, U, U, U, R, K, R]);
    h.controls.dependent_edge_reads() - before
}

/// Every rule over `WIDTH` predecessors decides from its counts, with the
/// completion advancing its successors itself (inline) and with every
/// completion deferred to propagation pages: the same states either way,
/// and at most one edge per rule join per predecessor outcome.
fn rules_at_width<B: Backend>(h: &mut Harness<B>) {
    let joins = RULES.len() as u64;
    let inline = run_rules(h, Limits::default(), "inline");
    let deferred = run_rules(
        h,
        Limits {
            fanout: 0,
            propagation_batch: 3,
            ..Limits::default()
        },
        "deferred",
    );
    for reads in [inline, deferred] {
        // WIDTH outcomes plus the retry's failed attempt, each read once
        // per join still waiting.
        assert!(
            reads <= joins * (WIDTH as u64 + 1),
            "{reads} edges read for {WIDTH} predecessors"
        );
        assert!(reads >= WIDTH as u64, "{reads}");
    }
}

/// A deactivated deployment with a wide join half settled is copied: the
/// copy validates (each waiting invocation's counts agree with its edges),
/// activates, and the join becomes ready on the copy after its last
/// predecessor, never before.
fn restored_width<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let names = roots(WIDTH);
    let run = e
        .submit(&wide_join_plan(&names, 0), &request("half"))
        .unwrap();
    let worker = e.register_worker("worker", "host").unwrap();
    let (first, rest) = names.split_at(WIDTH / 2);
    for name in first {
        let admission = admit(&mut e, &worker, &id(&run, name));
        e.complete(&succeed(&admission, name)).unwrap();
    }
    e.deactivate().unwrap();
    let mut copy = h.restore_copy();
    let mut restored = copy.engine();
    let report = restored.validate_restore().unwrap();
    assert!(report.problems.is_empty(), "{:?}", report.problems);
    assert_eq!(report.invocations, WIDTH as u64 + 1);
    let activated = restored.activate_restored().unwrap();
    assert!(activated.problems.is_empty() && activated.active);
    let worker = restored.register_worker("worker", "host").unwrap();
    for name in rest {
        assert_eq!(join_state(&mut restored, &run), InvocationState::Waiting);
        let admission = admit(&mut restored, &worker, &id(&run, name));
        restored.complete(&succeed(&admission, name)).unwrap();
    }
    assert_eq!(join_state(&mut restored, &run), InvocationState::Ready);
}

/// Propagation hints lost for half the roots: reconcile recounts the join
/// from every edge, once, and keeps it waiting; the other half's
/// propagation pages, run after that sweep, find those edges counted and
/// move only their own. The join becomes ready only after its last
/// predecessor, so no outcome was counted twice.
fn reconcile_at_width<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine_with(Limits {
        fanout: 0,
        propagation_batch: 16,
        ..Limits::default()
    });
    let names = roots(WIDTH);
    let run = e
        .submit(&wide_join_plan(&names, 0), &request("lost-hints"))
        .unwrap();
    let worker = e.register_worker("worker", "host").unwrap();
    let complete = |e: &mut E<B>, name: &str| {
        let admission = admit(e, &worker, &id(&run, name));
        e.complete(&succeed(&admission, name)).unwrap();
    };
    let sweep = |e: &mut E<B>| {
        let mut position = None;
        loop {
            position = e.reconcile(position.as_ref()).unwrap();
            if position.is_none() {
                return;
            }
        }
    };
    let (lost, kept) = names.split_at(WIDTH / 2);
    h.controls.lose_propagation(true);
    for name in lost {
        complete(&mut e, name);
    }
    h.controls.lose_propagation(false);
    // Kept hints, not yet drained: every root but the last.
    let (last, early) = kept.split_last().unwrap();
    for name in early {
        complete(&mut e, name);
    }
    let before = h.controls.dependent_edge_reads();
    sweep(&mut e);
    assert_eq!(
        h.controls.dependent_edge_reads() - before,
        WIDTH as u64,
        "one sweep reads the waiting join's edges once"
    );
    assert_eq!(join_state(&mut e, &run), InvocationState::Waiting);
    let before = h.controls.dependent_edge_reads();
    drain(&mut e);
    assert_eq!(
        h.controls.dependent_edge_reads() - before,
        early.len() as u64
    );
    assert_eq!(join_state(&mut e, &run), InvocationState::Waiting);
    complete(&mut e, last);
    drain(&mut e);
    assert_eq!(join_state(&mut e, &run), InvocationState::Ready);
    sweep(&mut e);
    assert_eq!(join_state(&mut e, &run), InvocationState::Ready);
}

/// A wide run whose join failed upstream is resumed: the linked run binds
/// every predecessor that succeeded (`succeeded` from its insert) and runs
/// the failed ones. The join's counts start from the bound outcomes, so it
/// waits for the reruns alone, reads one edge per rerun completion, and is
/// admitted with the bound inputs pinned to the parent's commits.
fn rerun_at_width<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let names = roots(WIDTH);
    let plan = wide_join_plan(&names, WIDTH);
    let parent = e.submit(&plan, &request("parent")).unwrap();
    let worker = e.register_worker("worker", "host").unwrap();
    let failing = [&names[7], &names[500], &names[WIDTH - 1]];
    for name in &names {
        let admission = admit(&mut e, &worker, &id(&parent, name));
        if failing.contains(&name) {
            e.complete(&fail(&admission, &format!("p-{name}"), "boom"))
                .unwrap();
        } else {
            e.complete(&succeed(&admission, &format!("p-{name}")))
                .unwrap();
        }
    }
    drain(&mut e);
    assert_eq!(join_state(&mut e, &parent), InvocationState::UpstreamFailed);

    let selection = Rerun {
        parent: "parent".into(),
        seeds: failing.iter().map(|name| (*name).clone()).collect(),
        downstream: true,
        upstream: false,
        partitions: None,
    };
    let (linked, decision) = e.rerun(&plan, &request("resume"), &selection).unwrap();
    let bound = decision
        .tasks
        .iter()
        .filter(|t| t.action == Action::Bind)
        .count();
    assert_eq!(bound, WIDTH - failing.len());
    assert_eq!(join_state(&mut e, &linked), InvocationState::Waiting);
    let before = h.controls.dependent_edge_reads();
    for (at, name) in failing.iter().enumerate() {
        assert_eq!(
            join_state(&mut e, &linked),
            InvocationState::Waiting,
            "{at}"
        );
        let admission = admit(&mut e, &worker, &id(&linked, name));
        e.complete(&succeed(&admission, &format!("l-{name}")))
            .unwrap();
    }
    assert_eq!(
        h.controls.dependent_edge_reads() - before,
        failing.len() as u64
    );
    assert_eq!(join_state(&mut e, &linked), InvocationState::Ready);
    let admitted = admit(&mut e, &worker, &id(&linked, "join"));
    assert_eq!(admitted.inputs.len(), WIDTH);
    for input in &admitted.inputs {
        let commit = &input.evidence.as_ref().unwrap().commit;
        let prefix = if failing.contains(&&input.edge.predecessor) {
            "l"
        } else {
            "p"
        };
        assert_eq!(commit, &format!("{prefix}-{}", input.edge.predecessor));
    }
}
