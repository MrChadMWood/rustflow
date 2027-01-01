//! Expansions on every backend: a producer's accepted success seals the
//! children of its template in the same transaction (R32-S18).
//!
//! Stable child identities whatever the discovery order, no child before
//! the seal and every child after it, and no rediscovery. The installed
//! journey `engine_keyed_children` shows the same through `rflow`.

use super::protected::{lose, resolution};
use super::*;
use crate::expansion::{self, ExpandSpec, Expanded};
use crate::link::Rerun;

pub(super) fn cases<B: Backend>() -> Vec<Case<B>> {
    vec![
        (
            "expansion_seals_its_children_with_the_producer_success",
            seals,
        ),
        (
            "a_repeated_discovery_in_another_order_names_the_same_children",
            stable_identities,
        ),
        (
            "a_lost_sealing_commit_leaves_no_child_and_a_lost_acknowledgement_every_child",
            seal_loss,
        ),
        ("a_join_reads_the_children_of_the_expansion", joins),
        (
            "a_join_counts_every_child_of_a_full_expansion_once_inline_and_by_propagation",
            counted_children,
        ),
        (
            "a_reconciled_or_cancelled_producer_seals_like_a_completion",
            reconciled_and_cancelled,
        ),
        ("expansion_refusals", refusals),
    ]
}

const TEMPLATE: &str = "leaf";

/// `leaf` reads the producer's value; one child per key.
fn template(producer: &str) -> ExpandSpec {
    let mut spec = task(TEMPLATE);
    spec.after = vec![EdgeSpec {
        predecessor: producer.into(),
        kind: EdgeKind::Data,
        slot: Some("return".into()),
        parameter: Some("row".into()),
        optional: false,
        binding: 0,
    }];
    ExpandSpec {
        over: producer.into(),
        task: spec,
        inputs: Vec::new(),
    }
}

/// A task after the expansion of `producer`.
fn join(name: &str, rule: TriggerRule, producer: &str) -> TaskSpec {
    let mut spec = task(name);
    spec.trigger_rule = rule;
    spec.after = vec![EdgeSpec {
        kind: EdgeKind::Expansion,
        ..EdgeSpec::control(producer)
    }];
    spec
}

fn expanding(tasks: Vec<TaskSpec>, producer: &str) -> PlanSpec {
    let mut plan = plan_of(tasks);
    plan.expand.insert(TEMPLATE.into(), template(producer));
    plan
}

fn expand(admission: &Admission, commit: &str, keys: &[&str]) -> Envelope {
    Envelope {
        expanded: Some(
            Expanded::of(TEMPLATE, keys.iter().map(|key| (*key).to_owned()))
                .expect("distinct keys"),
        ),
        ..succeed(admission, commit)
    }
}

fn child(key: &str) -> String {
    expansion::child_task(TEMPLATE, &expansion::canonical_key(key).unwrap())
}

fn states<S: Store>(e: &mut Engine<S>, run: &Submitted) -> BTreeMap<String, InvocationState> {
    e.run_page(&run.run, None, 100)
        .unwrap()
        .tasks
        .into_iter()
        .map(|(row, _)| (row.id.task, row.state))
        .collect()
}

fn seals<B: Backend>(h: &mut Harness<B>) {
    use InvocationState as S;
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    let plan = expanding(
        vec![
            task("discover"),
            join("gather", TriggerRule::AllSuccess, "discover"),
            after("report", TriggerRule::AllSuccess, &["gather"]),
        ],
        "discover",
    );
    let run = e.submit(&plan, &request("run")).unwrap();
    // The template is no invocation; the producer stores what it expands.
    assert_eq!(
        states(&mut e, &run),
        BTreeMap::from([
            ("discover".to_owned(), S::Ready),
            ("gather".to_owned(), S::Waiting),
            ("report".to_owned(), S::Waiting),
        ])
    );
    assert!(e.expansions(&run.run).unwrap().is_empty());
    let producer = admit(&mut e, &worker, &id(&run, "discover"));
    // Keys are compared in normalization form C: the decomposed spelling
    // is the composed key.
    let envelope = expand(&producer, "seal", &["plain", "e\u{301}"]);
    let receipt = e.complete(&envelope).unwrap();
    let (plain, accented) = (child("plain"), child("\u{e9}"));
    assert_eq!(
        states(&mut e, &run),
        BTreeMap::from([
            ("discover".to_owned(), S::Succeeded),
            ("gather".to_owned(), S::Waiting),
            (plain.clone(), S::Ready),
            (accented.clone(), S::Ready),
            ("report".to_owned(), S::Waiting),
        ])
    );
    let sealed = e.expansions(&run.run).unwrap();
    assert_eq!(sealed.len(), 1);
    // The run's task count is its invocations.
    assert_eq!(e.run_page(&run.run, None, 1).unwrap().run.unwrap().tasks, 5);
    assert_eq!(
        (
            sealed[0].producer.as_str(),
            sealed[0].template.as_str(),
            sealed[0].commit.as_str(),
            sealed[0].children,
        ),
        ("discover", TEMPLATE, "seal", 2)
    );
    assert_eq!(
        expansion::parse_manifest(&sealed[0].manifest).unwrap(),
        BTreeMap::from([
            ("plain".to_owned(), plain.clone()),
            ("\u{e9}".to_owned(), accented.clone()),
        ])
    );
    // A replay of the commit writes nothing and returns the receipt.
    assert_eq!(e.complete(&envelope).unwrap(), receipt);
    assert_eq!(e.expansions(&run.run).unwrap(), sealed);
    assert_eq!(states(&mut e, &run).len(), 5);
    // Another expansion under the accepted commit conflicts.
    rejected(
        e.complete(&expand(&producer, "seal", &["plain"])),
        Rejection::Conflict,
    );

    // A child is an ordinary invocation of the template: it reads the
    // producer's accepted value and is copied from the template.
    let first = admit(&mut e, &worker, &id(&run, &plain));
    assert_eq!(first.inputs.len(), 1);
    assert_eq!(first.inputs[0].edge.predecessor, "discover");
    assert!(first.inputs[0].evidence.is_some());
    let stored = row(&mut e, &id(&run, &plain));
    assert_eq!(stored.definition, template("discover").task.definition);
    e.complete(&succeed(&first, "child-plain")).unwrap();
    // The join waits for every child.
    assert_eq!(state(&mut e, &id(&run, "gather")), S::Waiting);
    let second = admit(&mut e, &worker, &id(&run, &accented));
    e.complete(&succeed(&second, "child-accented")).unwrap();
    assert_eq!(state(&mut e, &id(&run, "gather")), S::Ready);
    let gather = admit(&mut e, &worker, &id(&run, "gather"));
    e.complete(&succeed(&gather, "gather")).unwrap();
    let report = admit(&mut e, &worker, &id(&run, "report"));
    e.complete(&succeed(&report, "report")).unwrap();
    assert!(
        states(&mut e, &run)
            .values()
            .all(|state| *state == S::Succeeded)
    );
    // A sealed run replays its submission; nothing is rediscovered.
    assert!(e.submit(&plan, &request("run")).unwrap().replayed);
    assert_eq!(states(&mut e, &run).len(), 5);
}

/// A join after an expansion at `Limits::expansion_children` counts the
/// sealed children once each: when the sealing completion advances it
/// (fan-out within the bound) and when a propagation page does (fan-out 0,
/// the children's edges still `pending` when the first child completes).
/// It waits for the last child, never before, and each completion reads one
/// edge of it, plus the `pending` edges once.
fn counted_children<B: Backend>(h: &mut Harness<B>) {
    use InvocationState as S;
    let width = Limits::default().expansion_children;
    let keys: Vec<String> = (0..width).map(|at| format!("k{at:05}")).collect();
    let keys: Vec<&str> = keys.iter().map(String::as_str).collect();
    for (name, fanout) in [("inline", Limits::default().fanout), ("deferred", 0)] {
        let mut e = h.engine_with(Limits {
            fanout,
            ..Limits::default()
        });
        let worker = e.register_worker("worker", "host").unwrap();
        let plan = expanding(
            vec![
                task("discover"),
                join("gather", TriggerRule::AllSuccess, "discover"),
            ],
            "discover",
        );
        let run = e.submit(&plan, &request(name)).unwrap();
        let before = h.controls.dependent_edge_reads();
        let producer = admit(&mut e, &worker, &id(&run, "discover"));
        e.complete(&expand(&producer, &format!("{name}-discover"), &keys))
            .unwrap();
        let (last, first) = keys.split_last().unwrap();
        for key in first {
            let admission = admit(&mut e, &worker, &id(&run, &child(key)));
            e.complete(&succeed(&admission, &format!("{name}-{key}")))
                .unwrap();
        }
        drain(&mut e);
        assert_eq!(state(&mut e, &id(&run, "gather")), S::Waiting, "{name}");
        let admission = admit(&mut e, &worker, &id(&run, &child(last)));
        e.complete(&succeed(&admission, &format!("{name}-{last}")))
            .unwrap();
        drain(&mut e);
        assert_eq!(state(&mut e, &id(&run, "gather")), S::Ready, "{name}");
        // The producer's edge, every child's edge once as `pending` and
        // once at its completion.
        let reads = h.controls.dependent_edge_reads() - before;
        assert!(reads <= 1 + 2 * width as u64, "{name}: {reads} edges read");
        let gather = admit(&mut e, &worker, &id(&run, "gather"));
        e.complete(&succeed(&gather, &format!("{name}-gather")))
            .unwrap();
        assert_eq!(state(&mut e, &id(&run, "gather")), S::Succeeded);
    }
}

fn stable_identities<B: Backend>(h: &mut Harness<B>) {
    use InvocationState as S;
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    let mut discover = task("discover");
    discover.retry = Some(RetryPolicy::fixed(1, 1_000));
    let plan = expanding(vec![discover], "discover");
    // Two runs discover the same keys in opposite orders and spellings.
    let forward = e.submit(&plan, &request("forward")).unwrap();
    let backward = e.submit(&plan, &request("backward")).unwrap();
    let first = admit(&mut e, &worker, &id(&forward, "discover"));
    // The first discovery fails after its body ran and seals nothing.
    e.complete(&fail(&first, "attempt-1", "error")).unwrap();
    assert!(e.expansions(&forward.run).unwrap().is_empty());
    assert_eq!(states(&mut e, &forward).len(), 1);
    h.controls.advance(1_000 + SLACK);
    let second = admit(&mut e, &worker, &id(&forward, "discover"));
    e.complete(&expand(&second, "attempt-2", &["b", "a", "e\u{301}"]))
        .unwrap();
    let other = admit(&mut e, &worker, &id(&backward, "discover"));
    e.complete(&expand(&other, "other", &["\u{e9}", "a", "b"]))
        .unwrap();
    let children = |e: &mut E<B>, run: &Submitted| {
        expansion::parse_manifest(&e.expansions(&run.run).unwrap()[0].manifest).unwrap()
    };
    let sealed = children(&mut e, &forward);
    assert_eq!(sealed, children(&mut e, &backward));
    assert_eq!(sealed.len(), 3);
    // Every child exists once, under the identity its key alone decides.
    let rows = states(&mut e, &forward);
    assert_eq!(rows.len(), 4);
    for (key, task) in &sealed {
        assert_eq!(*task, child(key));
        assert_eq!(rows[task], S::Ready);
    }
}

fn seal_loss<B: Backend>(h: &mut Harness<B>) {
    use InvocationState as S;
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    let plan = expanding(
        vec![
            task("discover"),
            join("gather", TriggerRule::AllSuccess, "discover"),
        ],
        "discover",
    );
    let run = e.submit(&plan, &request("run")).unwrap();
    let producer = admit(&mut e, &worker, &id(&run, "discover"));
    let envelope = expand(&producer, "seal", &["a", "b"]);
    // The sealing commit is lost: no outcome, no expansion, no child.
    h.controls.fail_next_commit(CommitFault::CommitLost);
    assert!(matches!(e.complete(&envelope), Err(Error::CommitUnknown)));
    assert!(e.lookup("seal").unwrap().is_none());
    assert!(e.expansions(&run.run).unwrap().is_empty());
    assert_eq!(
        states(&mut e, &run),
        BTreeMap::from([
            ("discover".to_owned(), S::Running),
            ("gather".to_owned(), S::Waiting),
        ])
    );
    // Its acknowledgement is lost: the outcome, the manifest and every
    // child are there, once, and the repeated completion replays.
    h.controls
        .fail_next_commit(CommitFault::AcknowledgementLost);
    assert!(matches!(e.complete(&envelope), Err(Error::CommitUnknown)));
    let receipt = e.lookup("seal").unwrap().expect("the seal took effect");
    assert_eq!(e.complete(&envelope).unwrap(), receipt);
    assert_eq!(e.expansions(&run.run).unwrap().len(), 1);
    assert_eq!(
        states(&mut e, &run),
        BTreeMap::from([
            ("discover".to_owned(), S::Succeeded),
            ("gather".to_owned(), S::Waiting),
            (child("a"), S::Ready),
            (child("b"), S::Ready),
        ])
    );
    // The producer is not dispatched again: nothing is rediscovered.
    assert!(claim(&mut e, &worker, &id(&run, "discover")).is_none());
}

fn joins<B: Backend>(h: &mut Harness<B>) {
    use InvocationState as S;
    // One direct successor per completion: the others follow by
    // propagation, which reads the stored child edges.
    let mut e = h.engine_with(Limits {
        fanout: 1,
        ..Limits::default()
    });
    let worker = e.register_worker("worker", "host").unwrap();
    let plan = expanding(
        vec![
            task("discover"),
            join("all", TriggerRule::AllSuccess, "discover"),
            join("on-failure", TriggerRule::OnFailure, "discover"),
            join("done", TriggerRule::AllDone, "discover"),
        ],
        "discover",
    );
    // An expansion of no children is a join over nothing.
    let empty = e.submit(&plan, &request("empty")).unwrap();
    let producer = admit(&mut e, &worker, &id(&empty, "discover"));
    e.complete(&expand(&producer, "empty", &[])).unwrap();
    drain(&mut e);
    assert_eq!(e.expansions(&empty.run).unwrap()[0].children, 0);
    assert_eq!(state(&mut e, &id(&empty, "all")), S::Ready);
    assert_eq!(state(&mut e, &id(&empty, "done")), S::Ready);

    // A failed producer is a failed predecessor, and seals nothing.
    let failed = e.submit(&plan, &request("failed")).unwrap();
    let producer = admit(&mut e, &worker, &id(&failed, "discover"));
    e.complete(&fail(&producer, "failed", "error")).unwrap();
    drain(&mut e);
    assert!(e.expansions(&failed.run).unwrap().is_empty());
    assert_eq!(
        states(&mut e, &failed),
        BTreeMap::from([
            ("all".to_owned(), S::UpstreamFailed),
            ("on-failure".to_owned(), S::Ready),
            ("discover".to_owned(), S::Failed),
            ("done".to_owned(), S::Ready),
        ])
    );

    // With children, each rule reads the children and not the producer.
    let run = e.submit(&plan, &request("children")).unwrap();
    let producer = admit(&mut e, &worker, &id(&run, "discover"));
    e.complete(&expand(&producer, "children", &["a", "b"]))
        .unwrap();
    drain(&mut e);
    for join in ["all", "on-failure", "done"] {
        assert_eq!(state(&mut e, &id(&run, join)), S::Waiting, "{join}");
    }
    let a = admit(&mut e, &worker, &id(&run, &child("a")));
    e.complete(&fail(&a, "a", "error")).unwrap();
    drain(&mut e);
    assert_eq!(state(&mut e, &id(&run, "all")), S::UpstreamFailed);
    // A hook decides once every child settled.
    assert_eq!(state(&mut e, &id(&run, "on-failure")), S::Waiting);
    assert_eq!(state(&mut e, &id(&run, "done")), S::Waiting);
    let b = admit(&mut e, &worker, &id(&run, &child("b")));
    e.complete(&succeed(&b, "b")).unwrap();
    drain(&mut e);
    assert_eq!(state(&mut e, &id(&run, "on-failure")), S::Ready);
    assert_eq!(state(&mut e, &id(&run, "done")), S::Ready);
    // A join whose rule the children can no longer meet is skipped.
    let clean = e.submit(&plan, &request("clean")).unwrap();
    let producer = admit(&mut e, &worker, &id(&clean, "discover"));
    e.complete(&expand(&producer, "clean", &["a"])).unwrap();
    let only = admit(&mut e, &worker, &id(&clean, &child("a")));
    e.complete(&succeed(&only, "clean-a")).unwrap();
    drain(&mut e);
    assert_eq!(state(&mut e, &id(&clean, "all")), S::Ready);
    assert_eq!(state(&mut e, &id(&clean, "on-failure")), S::Skipped);
}

fn reconciled_and_cancelled<B: Backend>(h: &mut Harness<B>) {
    use InvocationState as S;
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    let plan = expanding(
        vec![
            task("discover"),
            join("gather", TriggerRule::AllSuccess, "discover"),
        ],
        "discover",
    );
    // A lost producer is held; reconciling its retained result seals.
    let run = e.submit(&plan, &request("held")).unwrap();
    let discover = id(&run, "discover");
    let lost = lose(h, &mut e, &worker, &discover);
    assert!(e.expansions(&run.run).unwrap().is_empty());
    // A reconciled success of a producer carries its expansion.
    rejected(
        e.resolve(&resolution(
            &discover,
            1,
            Resolve::ReconcileCompletion(Box::new(succeed(&lost, "retained"))),
        )),
        Rejection::Conflict,
    );
    e.resolve(&resolution(
        &discover,
        1,
        Resolve::ReconcileCompletion(Box::new(expand(&lost, "retained", &["a"]))),
    ))
    .unwrap();
    drain(&mut e);
    assert_eq!(
        states(&mut e, &run),
        BTreeMap::from([
            ("discover".to_owned(), S::Succeeded),
            ("gather".to_owned(), S::Waiting),
            (child("a"), S::Ready),
        ])
    );
    assert_eq!(e.expansions(&run.run).unwrap()[0].commit, "retained");

    // A run cancelled while its producer runs holds the producer; the
    // retained success reconciled afterwards still seals, and settles the
    // children as the cancellation settled every task it found.
    let run = e.submit(&plan, &request("cancelled")).unwrap();
    let discover = id(&run, "discover");
    let producer = admit(&mut e, &worker, &discover);
    e.cancel_run(&run.run).unwrap();
    rejected(
        e.complete(&expand(&producer, "late", &["a", "b"])),
        Rejection::Stale,
    );
    assert!(e.expansions(&run.run).unwrap().is_empty());
    e.resolve(&resolution(
        &discover,
        1,
        Resolve::ReconcileCompletion(Box::new(expand(&producer, "late", &["a", "b"]))),
    ))
    .unwrap();
    drain(&mut e);
    assert_eq!(e.expansions(&run.run).unwrap()[0].children, 2);
    for key in ["a", "b"] {
        assert_eq!(state(&mut e, &id(&run, &child(key))), S::Cancelled);
        assert!(claim(&mut e, &worker, &id(&run, &child(key))).is_none());
    }
    assert_eq!(state(&mut e, &id(&run, "gather")), S::Cancelled);
}

fn invalid(plan: &PlanSpec, limits: &Limits) -> Vec<&'static str> {
    plan::validate(plan, &request("invalid"), limits)
        .into_iter()
        .map(|found| found.code)
        .collect()
}

fn refusals<B: Backend>(h: &mut Harness<B>) {
    let limits = Limits {
        expansion_children: 2,
        ..Limits::default()
    };
    let mut e = h.engine_with(limits.clone());
    let worker = e.register_worker("worker", "host").unwrap();
    let plan = expanding(vec![task("discover"), task("plain")], "discover");
    let run = e.submit(&plan, &request("run")).unwrap();
    let producer = admit(&mut e, &worker, &id(&run, "discover"));
    let other = admit(&mut e, &worker, &id(&run, "plain"));
    // A producer's success carries the expansion of its own template.
    rejected(e.complete(&succeed(&producer, "bare")), Rejection::Conflict);
    let mut wrong = expand(&producer, "wrong", &["a"]);
    wrong.expanded = Expanded::of("other", ["a".to_owned()]);
    rejected(e.complete(&wrong), Rejection::Conflict);
    // No other task expands, and no failure does.
    rejected(
        e.complete(&expand(&other, "plain", &["a"])),
        Rejection::Conflict,
    );
    let mut failure = fail(&producer, "failure", "error");
    failure.expanded = Expanded::of(TEMPLATE, ["a".to_owned()]);
    assert!(e.complete(&failure).is_err());
    // More children than the limit, and keys out of form, are malformed.
    assert!(
        e.complete(&expand(&producer, "many", &["a", "b", "c"]))
            .is_err()
    );
    let mut unordered = expand(&producer, "unordered", &["a", "b"]);
    unordered.expanded.as_mut().unwrap().keys.reverse();
    assert!(e.complete(&unordered).is_err());
    let mut decomposed = expand(&producer, "decomposed", &["a"]);
    decomposed.expanded.as_mut().unwrap().keys = vec!["e\u{301}".to_owned()];
    assert!(e.complete(&decomposed).is_err());
    // Nothing above was accepted.
    assert!(e.expansions(&run.run).unwrap().is_empty());
    assert_eq!(states(&mut e, &run).len(), 2);
    e.complete(&expand(&producer, "sealed", &["a", "b"]))
        .unwrap();

    // A linked rerun of a plan with an expansion is refused.
    let rerun = Rerun {
        parent: run.run.clone(),
        seeds: vec!["discover".into()],
        downstream: true,
        upstream: false,
        partitions: None,
    };
    for result in [
        e.preview_rerun(&plan, &rerun).map(drop),
        e.rerun(&plan, &request("again"), &rerun).map(drop),
    ] {
        match result {
            Err(Error::Invalid(found)) => {
                assert_eq!(found[0].code, expansion::RERUN_EXPANSION_UNSUPPORTED);
            }
            other => panic!("expected a refusal, got {other:?}"),
        }
    }

    // Plan refusals, all before anything is written.
    let limits = Limits::default();
    let code = [expansion::INVALID_EXPANSION];
    let with = |change: &dyn Fn(&mut PlanSpec)| {
        let mut plan = expanding(vec![task("discover"), task("other")], "discover");
        change(&mut plan);
        invalid(&plan, &limits)
    };
    assert!(with(&|_| ()).is_empty());
    // The producer must be a task; one template per producer.
    assert_eq!(
        with(&|plan| plan.expand.get_mut(TEMPLATE).unwrap().over = "nobody".into()),
        code
    );
    assert_eq!(
        with(&|plan| {
            let mut second = template("discover");
            second.task.task = "second".into();
            plan.expand.insert("second".into(), second);
        }),
        code
    );
    // A template is not a task, carries its own name and is not shaped
    // like a child; neither is any task of the plan.
    assert_eq!(
        with(&|plan| {
            let spec = plan.expand.remove(TEMPLATE).unwrap();
            plan.expand.insert(
                "other".into(),
                ExpandSpec {
                    task: TaskSpec {
                        task: "other".into(),
                        ..spec.task
                    },
                    ..spec
                },
            );
        }),
        code
    );
    assert_eq!(
        with(&|plan| plan.expand.get_mut(TEMPLATE).unwrap().task.task = "renamed".into()),
        code
    );
    assert_eq!(
        with(&|plan| {
            let mut shaped = task(&child("a"));
            shaped.task = child("a");
            plan.tasks.push(shaped);
            plan.tasks.sort_by(|a, b| a.task.cmp(&b.task));
        }),
        code
    );
    // A template's only predecessor is its producer.
    assert_eq!(
        with(&|plan| plan.expand.get_mut(TEMPLATE).unwrap().task.after.clear()),
        code
    );
    assert_eq!(
        with(&|plan| {
            plan.expand.get_mut(TEMPLATE).unwrap().task.after = vec![EdgeSpec::control("other")];
        }),
        code
    );
    // Row inputs are distinct ascending names.
    assert_eq!(
        with(&|plan| {
            plan.expand.get_mut(TEMPLATE).unwrap().inputs = vec!["b".into(), "a".into()];
        }),
        code
    );
    // No once target, write scope or checkpoint; no facet keyed by it.
    assert_eq!(
        with(&|plan| plan.expand.get_mut(TEMPLATE).unwrap().task.checkpoint = Some(codec())),
        code
    );
    assert_eq!(
        with(&|plan| {
            plan.expand.get_mut(TEMPLATE).unwrap().task.writes =
                vec![plan::WriteScope::resource("ledger")];
        }),
        code
    );
    // What a task declares is checked as a task's.
    assert_eq!(
        with(
            &|plan| plan.expand.get_mut(TEMPLATE).unwrap().task.definition = "not-a-digest".into()
        ),
        ["INVALID_DIGEST"]
    );
    // An expansion edge names a producer of an expansion, alone.
    assert_eq!(
        with(&|plan| plan
            .tasks
            .push(join("zjoin", TriggerRule::AllSuccess, "other"))),
        ["INVALID_EDGE"]
    );
    assert!(
        with(&|plan| plan
            .tasks
            .push(join("zjoin", TriggerRule::AllSuccess, "discover")))
        .is_empty()
    );
    let mut bare = plan_of(vec![
        task("discover"),
        join("gather", TriggerRule::AllSuccess, "discover"),
    ]);
    assert_eq!(invalid(&bare, &limits), ["INVALID_EDGE"]);
    // An evaluator plan expands nothing.
    bare = expanding(vec![task("discover")], "discover");
    bare.evaluator = Some(plan::Evaluator::Sensor);
    assert!(invalid(&bare, &limits).contains(&expansion::INVALID_EXPANSION));
}
