//! Run retention on every backend: the union of explicit keep rules, the
//! guards, bounded removal behind an `expiring` tombstone, a removal left
//! half done, a policy loosened after selection, `RUN_EXPIRED`, pins, and
//! the schema's refusal of every delete of a run's rows without an
//! `expiring` tombstone.

use super::protected::{asset, scoped};
use super::*;
use crate::link::Rerun;
use crate::maintenance::MaintenanceSettings;
use crate::project::{Desired, DesiredResource, Value as Setting};
use crate::retention::{Decision, Reason};
use serde_json::{Value as Json, json};

pub(super) fn cases<B: Backend>() -> Vec<Case<B>> {
    vec![
        (
            "run_retention_keeps_a_run_while_any_explicit_rule_keeps_it",
            union_of_rules,
        ),
        (
            "run_retention_never_removes_guarded_pinned_or_linked_runs",
            guards_keep,
        ),
        (
            "run_removal_is_bounded_resumes_after_a_lost_worker_and_leaves_a_tombstone",
            bounded_removal,
        ),
        (
            "a_policy_loosened_after_selection_keeps_the_run",
            loosened_policy,
        ),
        (
            "the_schema_refuses_every_delete_of_a_run_without_an_expiring_tombstone",
            forbidden_deletes,
        ),
        (
            "on_demand_maintenance_rehearses_without_writing_and_runs_before_its_interval",
            on_demand,
        ),
    ]
}

const RUNS: &[MaintenanceKind] = &[MaintenanceKind::RetentionRuns];
const DAY: i64 = 86_400_000;

pub(super) fn engine<B: Backend>(h: &mut Harness<B>, batch: u32) -> E<B> {
    let mut e = h.engine();
    e.set_maintenance(MaintenanceSettings {
        batch,
        ..MaintenanceSettings::default()
    })
    .unwrap();
    e
}

pub(super) fn rule(path: &str, value: Json) -> Setting {
    Setting {
        path: path.into(),
        value,
        origin: "explicit".into(),
        source: "rflow.yaml:7".into(),
    }
}

fn default(path: &str, value: Json) -> Setting {
    Setting {
        origin: "default".into(),
        source: "builtin".into(),
        ..rule(path, value)
    }
}

/// Apply a `retention_policy runs` with these values.
pub(super) fn apply_policy<S: Store>(e: &mut Engine<S>, values: Vec<Setting>) {
    let desired = Desired {
        project: "retained".into(),
        target: "prod".into(),
        namespace: "deployment".into(),
        flows: Vec::new(),
        policy: crate::eligibility::PolicySpec::parse(b"{}").unwrap(),
        policy_values: Vec::new(),
        resources: vec![DesiredResource {
            kind: ResourceKind::RetentionPolicy,
            name: "runs".into(),
            values,
        }],
        warnings: Vec::new(),
        on_missing: Default::default(),
        take_ownership: false,
        automations: Vec::new(),
        automation_on_missing: crate::project::OnMissing::Retire,
        partitions: Default::default(),
    };
    let plan = e.plan_project(&desired).unwrap();
    e.apply_project(&plan.document, Some("ci"), None).unwrap();
}

/// Run every task of `run` to completion, failing those in `fails`.
pub(super) fn finish<S: Store>(e: &mut Engine<S>, worker: &str, _run: &Submitted, fails: &[&str]) {
    loop {
        drain(e);
        let Some(next) = e.claim(worker, &Selector::default(), LEASE).unwrap() else {
            break;
        };
        let task = next.invocation.id.task.clone();
        let commit = format!("{}-{task}", next.invocation.id.run);
        if fails.contains(&task.as_str()) {
            e.complete(&fail(&next, &commit, "boom")).unwrap();
        } else {
            e.complete(&succeed(&next, &commit)).unwrap();
        }
    }
    drain(e);
}

fn explain<S: Store>(e: &mut Engine<S>, run: &str) -> crate::retention::RunRetention {
    let mut report = e.explain_retention(Some(run), None, 1).unwrap().unwrap();
    assert_eq!(report.runs.len(), 1);
    report.runs.remove(0)
}

pub(super) fn kept<S: Store>(e: &mut Engine<S>, run: &str) -> Vec<Reason> {
    match explain(e, run).decision {
        Decision::Kept(reasons) => reasons,
        other => panic!("{run} must be kept, got {other:?}"),
    }
}

/// Make `retention.runs` due, then claim and complete it until it is not
/// due now. Returns the runs removed.
pub(super) fn retain_all<S: Store>(
    e: &mut Engine<S>,
    controls: &Controls,
    worker: &str,
) -> Vec<String> {
    controls.advance(
        e.maintenance_settings()
            .interval_ms(MaintenanceKind::RetentionRuns),
    );
    let mut removed = Vec::new();
    while let Some(claim) = e.claim_maintenance(worker, RUNS, LEASE).unwrap() {
        let step = e.complete_maintenance(&claim.fence).unwrap();
        removed.extend(step.items);
        if !step.more {
            break;
        }
    }
    removed
}

fn expired<T: std::fmt::Debug>(result: Result<T>) {
    match result {
        Err(Error::Invalid(found)) => assert_eq!(found[0].code, "RUN_EXPIRED"),
        other => panic!("expected RUN_EXPIRED, got {other:?}"),
    }
}

fn union_of_rules<B: Backend>(h: &mut Harness<B>) {
    let mut e = engine(h, 256);
    let worker = e.register_worker("worker", "host").unwrap();
    let plan = plan_of(vec![task("a"), task("b")]);
    // Without a policy nothing is due and the job is not claimable.
    let mut runs = Vec::new();
    for (name, fails) in [
        ("r1", &["a"][..]),
        ("r2", &[]),
        ("r3", &[]),
        ("r4", &["b"]),
        ("r5", &[]),
    ] {
        let run = e.submit(&plan, &request(name)).unwrap();
        finish(&mut e, &worker, &run, fails);
        runs.push(run);
        h.controls.advance(SLACK);
    }
    assert_eq!(kept(&mut e, "r1"), vec![Reason::NoRule]);
    assert_eq!(e.claim_maintenance(&worker, RUNS, LEASE).unwrap(), None);
    // Only explicit rules count: a default `forever` is no rule at all.
    apply_policy(&mut e, vec![default("keep-for", json!("forever"))]);
    assert!(!e.run_policy().unwrap().active());
    assert_eq!(e.claim_maintenance(&worker, RUNS, LEASE).unwrap(), None);

    // keep-last 2 alone: the three oldest of the plan are due.
    apply_policy(
        &mut e,
        vec![
            rule("keep-last", json!(2)),
            rule("failed.keep-for", json!("3d")),
        ],
    );
    assert_eq!(
        kept(&mut e, "r4"),
        vec![Reason::KeepLast, Reason::FailedKeepFor]
    );
    assert_eq!(kept(&mut e, "r5"), vec![Reason::KeepLast]);
    // A failed run is also kept by failed.keep-for, until it ages out.
    assert_eq!(kept(&mut e, "r1"), vec![Reason::FailedKeepFor]);
    let report = e.explain_retention(None, None, 10).unwrap().unwrap();
    let states: Vec<(&str, &str)> = report
        .runs
        .iter()
        .map(|r| (r.run.as_str(), r.state()))
        .collect();
    assert_eq!(
        states,
        [
            ("r1", "kept"),
            ("r2", "due"),
            ("r3", "due"),
            ("r4", "kept"),
            ("r5", "kept")
        ]
    );
    assert_eq!(
        explain(&mut e, "r2").decision,
        Decision::Due(vec![Reason::KeepLast])
    );
    assert_eq!(retain_all(&mut e, &h.controls, &worker), ["r2", "r3"]);
    // Union: keep-for keeps what keep-last lets go.
    apply_policy(
        &mut e,
        vec![
            rule("keep-last", json!(1)),
            rule("keep-for", json!("2d")),
            rule("failed.keep-for", json!("3d")),
        ],
    );
    assert_eq!(
        kept(&mut e, "r4"),
        vec![Reason::KeepFor, Reason::FailedKeepFor]
    );
    assert_eq!(
        retain_all(&mut e, &h.controls, &worker),
        Vec::<String>::new()
    );
    h.controls.advance(2 * DAY + SLACK);
    assert_eq!(kept(&mut e, "r1"), vec![Reason::FailedKeepFor]);
    assert_eq!(kept(&mut e, "r5"), vec![Reason::KeepLast]);
    assert_eq!(
        retain_all(&mut e, &h.controls, &worker),
        Vec::<String>::new()
    );
    h.controls.advance(DAY);
    assert_eq!(retain_all(&mut e, &h.controls, &worker), ["r1", "r4"]);
    assert_eq!(kept(&mut e, "r5"), vec![Reason::KeepLast]);

    // A removed run answers from its tombstone and its id is never reused.
    let removed = explain(&mut e, "r1");
    let tombstone = removed.tombstone.clone().expect("tombstoned");
    assert_eq!(removed.state(), "removed");
    assert_eq!(tombstone.outcome, RunOutcome::Failed);
    assert_eq!(tombstone.tasks, 2);
    assert_eq!(tombstone.rule, "keep_for,keep_last,failed_keep_for");
    assert!(tombstone.removed_at_ms.is_some());
    assert_eq!(e.run_summary("r1").unwrap(), None);
    assert!(e.run_page("r1", None, 10).unwrap().run.is_none());
    expired(e.submit(&plan, &request("r1")));
    expired(e.rerun(
        &plan,
        &request("again"),
        &Rerun {
            parent: "r2".into(),
            seeds: vec!["a".into()],
            downstream: false,
            upstream: false,
            partitions: None,
        },
    ));
    assert!(e.run_summary("again").unwrap().is_none(), "nothing created");
    let tombstones = e.tombstones(None, 10).unwrap();
    assert_eq!(
        tombstones
            .iter()
            .map(|t| t.run.as_str())
            .collect::<Vec<_>>(),
        ["r1", "r2", "r3", "r4"]
    );
}

fn guards_keep<B: Backend>(h: &mut Harness<B>) {
    let mut e = engine(h, 256);
    let worker = e.register_worker("worker", "host").unwrap();
    apply_policy(&mut e, vec![rule("keep-for", json!("1s"))]);
    let plan = plan_of(vec![task("a"), task("b")]);
    // Unfinished: a running task.
    let running = e.submit(&plan, &request("running")).unwrap();
    admit(&mut e, &worker, &id(&running, "a"));
    // Held: an expired lease of protected work is held with its reservation.
    let held_plan = plan_of(vec![scoped("h", vec![asset("target", None)], false)]);
    let held = e.submit(&held_plan, &request("held")).unwrap();
    e.claim(&worker, &Selector::only(&id(&held, "h")), 1_000)
        .unwrap()
        .unwrap();
    h.controls.advance(1_000 + SLACK);
    assert_eq!(e.recover_expired(&id(&held, "h")).unwrap(), Recovery::Held);
    // Deferred: a checkpoint task waits for its wake, a day after the
    // policy would remove the run.
    let deferred_plan = plan_of(vec![super::checkpoints::resumable("d")]);
    let deferred = e.submit(&deferred_plan, &request("deferred")).unwrap();
    let admission = admit(&mut e, &worker, &id(&deferred, "d"));
    e.defer(&Deferral {
        delay_ms: u32::try_from(2 * DAY).unwrap(),
        ..super::checkpoints::deferral(&admission, "deferred-d", 1, b"later")
    })
    .unwrap();
    // Pinned and linked: finished runs only a guard keeps.
    let pinned = e.submit(&plan, &request("pinned")).unwrap();
    finish(&mut e, &worker, &pinned, &[]);
    let parent = e.submit(&plan, &request("parent")).unwrap();
    finish(&mut e, &worker, &parent, &["b"]);
    let (child, _) = e
        .rerun(
            &plan,
            &request("child"),
            &Rerun {
                parent: "parent".into(),
                seeds: vec!["b".into()],
                downstream: false,
                upstream: false,
                partitions: None,
            },
        )
        .unwrap();
    finish(&mut e, &worker, &child, &[]);
    assert!(e.binding("child", "a").unwrap().is_some());
    e.pin_run("pinned", Some("audit")).unwrap();
    expired_or_unknown(e.pin_run("absent", None), "RUN_NOT_FOUND");
    h.controls.advance(DAY);

    assert_eq!(kept(&mut e, "running"), vec![Reason::UnfinishedTask]);
    assert_eq!(
        kept(&mut e, "held"),
        vec![
            Reason::HeldTask,
            Reason::OpenHold,
            Reason::ActiveReservation
        ]
    );
    assert_eq!(kept(&mut e, "deferred"), vec![Reason::DeferredTask]);
    assert_eq!(kept(&mut e, "pinned"), vec![Reason::Pinned]);
    assert_eq!(kept(&mut e, "parent"), vec![Reason::LinkedRerun]);
    assert_eq!(
        explain(&mut e, "child").decision,
        Decision::Due(vec![Reason::KeepFor])
    );
    // The child itself is due; once it is removed nothing binds its
    // parent, which the same pass then removes.
    assert_eq!(
        retain_all(&mut e, &h.controls, &worker),
        ["child", "parent"]
    );
    assert_eq!(kept(&mut e, "pinned"), vec![Reason::Pinned]);
    assert!(e.unpin_run("pinned").unwrap());
    assert!(!e.unpin_run("pinned").unwrap());
    assert_eq!(retain_all(&mut e, &h.controls, &worker), ["pinned"]);
    expired_or_unknown(e.pin_run("parent", None), "RUN_EXPIRED");
    assert_eq!(kept(&mut e, "running"), vec![Reason::UnfinishedTask]);
    assert_eq!(kept(&mut e, "deferred"), vec![Reason::DeferredTask]);
    assert!(e.run_summary("held").unwrap().is_some());
    assert!(e.run_summary("deferred").unwrap().is_some());
}

fn expired_or_unknown<T: std::fmt::Debug>(result: Result<T>, code: &str) {
    match result {
        Err(Error::Invalid(found)) => assert_eq!(found[0].code, code),
        other => panic!("expected {code}, got {other:?}"),
    }
}

fn bounded_removal<B: Backend>(h: &mut Harness<B>) {
    // Three rows a step: a run of 4 tasks takes several transactions.
    let mut e = engine(h, 3);
    let worker = e.register_worker("worker", "host").unwrap();
    let other = e.register_worker("other", "host").unwrap();
    let plan = plan_of(vec![task("a"), task("b"), task("c"), task("d")]);
    for name in ["old", "new"] {
        let run = e.submit(&plan, &request(name)).unwrap();
        finish(&mut e, &worker, &run, &[]);
        h.controls.advance(SLACK);
    }
    apply_policy(&mut e, vec![rule("keep-last", json!(1))]);
    // Selection and mark: one transaction, nothing deleted yet.
    let claim = e.claim_maintenance(&worker, RUNS, LEASE).unwrap().unwrap();
    let marked = e.complete_maintenance(&claim.fence).unwrap();
    assert!(marked.items.is_empty() && marked.more);
    let tombstone = e.tombstone("old").unwrap().expect("marked");
    assert_eq!(tombstone.state, TombstoneState::Expiring);
    // An expiring run answers from its tombstone, never from its rows.
    assert_eq!(e.run_summary("old").unwrap(), None);
    assert_eq!(explain(&mut e, "old").state(), "expiring");
    expired(e.submit(&plan, &request("old")));
    let newest = |e: &mut Engine<_>, after| -> Vec<(String, RunState)> {
        e.list_runs(&RunListing {
            newest: true,
            after,
            limit: 10,
            ..RunListing::default()
        })
        .unwrap()
        .into_iter()
        .map(|listed| (listed.run.run, listed.state))
        .collect()
    };
    // `runs list` shows the run being removed as expiring.
    assert_eq!(
        newest(&mut e, None),
        [
            ("new".to_owned(), RunState::Succeeded),
            ("old".to_owned(), RunState::Expiring)
        ]
    );

    // One bounded delete step, then the worker is lost mid-removal.
    let claim = e.claim_maintenance(&worker, RUNS, LEASE).unwrap().unwrap();
    let partial = e.complete_maintenance(&claim.fence).unwrap();
    assert!(partial.items.is_empty() && partial.more);
    let lost = e.claim_maintenance(&worker, RUNS, LEASE).unwrap().unwrap();
    assert_eq!(e.claim_maintenance(&other, RUNS, LEASE).unwrap(), None);
    h.controls.advance(i64::from(LEASE) + SLACK);
    // The next worker finishes the removal under a higher epoch.
    let mut steps = 0;
    let mut removed = Vec::new();
    while let Some(claim) = e.claim_maintenance(&other, RUNS, LEASE).unwrap() {
        assert!(claim.fence.epoch > lost.fence.epoch);
        let step = e.complete_maintenance(&claim.fence).unwrap();
        steps += 1;
        removed.extend(step.items);
        if !step.more {
            break;
        }
    }
    assert!(steps >= 3, "removal is bounded: {steps} steps");
    assert_eq!(removed, ["old"]);
    assert!(matches!(
        e.complete_maintenance(&lost.fence),
        Err(Error::Rejected(Rejection::Stale))
    ));
    let done = e.tombstone("old").unwrap().unwrap();
    assert_eq!(done.state, TombstoneState::Removed);
    assert_eq!(
        (done.tasks, done.outcome, done.rule.as_str()),
        (4, RunOutcome::Succeeded, "keep_last")
    );
    let mut store = h.connect();
    let mut tx = store.begin(Intent::Read).unwrap();
    assert!(tx.load_run_extent("old").unwrap().is_empty());
    assert!(!tx.load_run_extent("new").unwrap().is_empty());
    drop(tx);
    assert!(e.run_summary("new").unwrap().is_some());
    // A removed run is listed no more; a newest-first page may still
    // continue after it, from its tombstone's creation time.
    assert_eq!(newest(&mut e, None).len(), 1);
    assert!(newest(&mut e, Some("old")).is_empty());
    // The plan revision survives for the retained run (and for any later
    // owner of the rule that removes revisions).
    assert!(e.plan_document(&tombstone.revision).unwrap().is_some());
}

fn loosened_policy<B: Backend>(h: &mut Harness<B>) {
    let mut e = engine(h, 256);
    let worker = e.register_worker("worker", "host").unwrap();
    let plan = plan_of(vec![task("a")]);
    for name in ["first", "second"] {
        let run = e.submit(&plan, &request(name)).unwrap();
        finish(&mut e, &worker, &run, &[]);
        h.controls.advance(SLACK);
    }
    apply_policy(&mut e, vec![rule("keep-last", json!(1))]);
    assert_eq!(
        explain(&mut e, "first").decision,
        Decision::Due(vec![Reason::KeepLast])
    );
    let claim = e
        .claim_maintenance(&worker, RUNS, LEASE)
        .unwrap()
        .expect("selected");
    apply_policy(&mut e, vec![rule("keep-last", json!(5))]);
    let step = e.complete_maintenance(&claim.fence).unwrap();
    assert!(step.items.is_empty() && !step.more);
    assert_eq!(e.tombstone("first").unwrap(), None);
    assert_eq!(kept(&mut e, "first"), vec![Reason::KeepLast]);
    assert!(e.run_summary("first").unwrap().is_some());
}

fn forbidden_deletes<B: Backend>(h: &mut Harness<B>) {
    let mut e = engine(h, 256);
    let worker = e.register_worker("worker", "host").unwrap();
    // A run with a row in most of its tables: outputs, acceptances, events,
    // edges, attempts, a link and a binding, and a held reservation.
    let plan = plan_of(vec![
        task("a"),
        after("b", TriggerRule::AllSuccess, &["a"]),
        scoped("h", vec![asset("target", None)], false),
    ]);
    let parent = e.submit(&plan, &request("parent")).unwrap();
    for name in ["a", "b"] {
        let admitted = admit(&mut e, &worker, &id(&parent, name));
        e.complete(&succeed(&admitted, &format!("p-{name}")))
            .unwrap();
        drain(&mut e);
    }
    e.claim(&worker, &Selector::only(&id(&parent, "h")), 1_000)
        .unwrap()
        .unwrap();
    h.controls.advance(1_000 + SLACK);
    assert_eq!(
        e.recover_expired(&id(&parent, "h")).unwrap(),
        Recovery::Held
    );
    let (child, _) = e
        .rerun(
            &plan,
            &request("child"),
            &Rerun {
                parent: "parent".into(),
                seeds: vec!["b".into()],
                downstream: false,
                upstream: false,
                partitions: None,
            },
        )
        .unwrap();
    finish(&mut e, &worker, &child, &["h"]);
    let mut store = h.connect();
    let mut extent = |run: &str| {
        let mut tx = store.begin(Intent::Read).unwrap();
        tx.load_run_extent(run).unwrap()
    };
    let before = (extent("parent"), extent("child"));
    let tables: Vec<RunTable> = before
        .0
        .iter()
        .chain(&before.1)
        .map(|(table, _)| *table)
        .collect();
    for table in [
        RunTable::Output,
        RunTable::Acceptance,
        RunTable::Binding,
        RunTable::RunLink,
        RunTable::EventOutbox,
        RunTable::Edge,
        RunTable::Reservation,
        RunTable::Hold,
        RunTable::Attempt,
        RunTable::Invocation,
        RunTable::Run,
    ] {
        assert!(tables.contains(&table), "{table:?} has rows");
    }
    let mut store = h.connect();
    // Every delete of every table of either run is refused, one at a time.
    for run in ["parent", "child"] {
        for table in RunTable::ALL {
            if *table == RunTable::Propagation {
                continue;
            }
            let mut tx = store.begin(Intent::Write).unwrap();
            let result = tx.apply(vec![Mutation::DeleteRunRows {
                run: run.into(),
                table: *table,
                limit: 1000,
            }]);
            let has_rows = (if run == "parent" {
                &before.0
            } else {
                &before.1
            })
            .iter()
            .any(|(t, _)| t == table);
            if has_rows {
                assert!(
                    matches!(result, Err(StoreError::Conflict(_))),
                    "{run} {table:?}: {result:?}"
                );
            } else {
                result.unwrap();
            }
            drop(tx);
        }
    }
    let mut store = h.connect();
    let mut tx = store.begin(Intent::Read).unwrap();
    assert_eq!(
        (
            tx.load_run_extent("parent").unwrap(),
            tx.load_run_extent("child").unwrap()
        ),
        before,
        "nothing was deleted"
    );
    drop(tx);
    // A removed tombstone does not open the guard either.
    let mut tx = store.begin(Intent::Write).unwrap();
    tx.apply(vec![Mutation::InsertTombstone(RunTombstoneRow {
        run: "child".into(),
        flow: None,
        revision: child.revision.clone(),
        outcome: RunOutcome::Failed,
        tasks: 3,
        created_at_ms: 0,
        finished_at_ms: 0,
        rule: "test".into(),
        policy_generation: 0,
        decided_at_ms: 0,
        state: TombstoneState::Removed,
        removed_at_ms: Some(0),
        archive_batch: None,
    })])
    .unwrap();
    let refused = tx.apply(vec![Mutation::DeleteRunRows {
        run: "child".into(),
        table: RunTable::Invocation,
        limit: 1,
    }]);
    assert!(
        matches!(refused, Err(StoreError::Conflict(_))),
        "{refused:?}"
    );
}

/// The shared reader never returns part of a run: a run being removed is
/// only its tombstone.
pub(super) fn snapshot_of_an_expiring_run<B: Backend>(h: &mut Harness<B>)
where
    B::Store: flow_store_api::read::Sessions,
{
    use flow_store_api::read::{self, Scope};
    let mut e = engine(h, 3);
    let worker = e.register_worker("worker", "host").unwrap();
    let plan = plan_of(vec![task("a"), task("b"), task("c"), task("d")]);
    for name in ["old", "new"] {
        let run = e.submit(&plan, &request(name)).unwrap();
        finish(&mut e, &worker, &run, &[]);
        h.controls.advance(SLACK);
    }
    apply_policy(&mut e, vec![rule("keep-last", json!(1))]);
    for _ in 0..2 {
        // The mark, then one bounded delete: "old" is partly deleted.
        let claim = e.claim_maintenance(&worker, RUNS, LEASE).unwrap().unwrap();
        let step = e.complete_maintenance(&claim.fence).unwrap();
        assert!(step.items.is_empty() && step.more);
    }
    let mut store = h.connect();
    for scope in [Scope::Deployment, Scope::Run("old")] {
        let s = read::session(&mut store, Intent::Read, |session| {
            read::snapshot(session, scope, 1_000)
        })
        .unwrap()
        .expect("within bounds");
        let tombstones: Vec<_> = s
            .tombstones
            .iter()
            .map(|t| (t.run.as_str(), t.state))
            .collect();
        assert_eq!(tombstones, [("old", TombstoneState::Expiring)]);
        assert!(s.runs.iter().all(|r| r.run == "new"));
        assert!(s.invocations.iter().all(|r| r.id.run == "new"));
        assert!(s.attempts.iter().all(|r| r.invocation.run == "new"));
        assert!(s.acceptances.iter().all(|r| r.invocation.run == "new"));
        assert!(s.events.iter().all(|r| r.event.run == "new"));
        assert!(s.edges.iter().all(|r| r.run == "new"));
        let commits: Vec<_> = s.acceptances.iter().map(|a| a.commit.as_str()).collect();
        assert!(
            s.outputs
                .iter()
                .all(|o| commits.contains(&o.commit.as_str()))
        );
    }
}

/// `rflow maintenance run`: a dry run names what the steps would remove and
/// writes nothing; `due_now` makes a job with work due before its
/// interval, and leaves alone one already due or with nothing to do.
fn on_demand<B: Backend>(h: &mut Harness<B>) {
    let mut e = engine(h, 1);
    let worker = e.register_worker("worker", "host").unwrap();
    let plan = plan_of(vec![task("a")]);
    for name in ["r1", "r2", "r3"] {
        let run = e.submit(&plan, &request(name)).unwrap();
        finish(&mut e, &worker, &run, &[]);
        h.controls.advance(SLACK);
    }
    // No rule: nothing to rehearse, nothing made due.
    assert_eq!(
        e.rehearse_maintenance(MaintenanceKind::RetentionRuns)
            .unwrap(),
        Some((Vec::new(), false))
    );
    assert_eq!(e.due_now(RUNS).unwrap(), Vec::new());
    apply_policy(&mut e, vec![rule("keep-last", json!(1))]);
    let job = |e: &mut E<B>| {
        e.maintenance()
            .unwrap()
            .jobs
            .into_iter()
            .find(|job| job.kind == MaintenanceKind::RetentionRuns)
            .unwrap()
    };
    let before = job(&mut e);
    // One row a step (batch 1): the rehearsal walks every step.
    assert_eq!(
        e.rehearse_maintenance(MaintenanceKind::RetentionRuns)
            .unwrap(),
        Some((vec!["r1".to_owned(), "r2".to_owned()], false))
    );
    assert_eq!(job(&mut e), before, "the dry run changed the job");
    assert!(e.run_summary("r1").unwrap().is_some());
    assert_eq!(e.tombstone("r1").unwrap(), None);
    assert_eq!(
        explain(&mut e, "r1").decision,
        Decision::Due(vec![Reason::KeepLast])
    );
    // A step done outside the store is not rehearsed here.
    assert_eq!(
        e.rehearse_maintenance(MaintenanceKind::CatalogExport)
            .unwrap(),
        None
    );
    let mut removed = Vec::new();
    while let Some(claim) = e.claim_maintenance(&worker, RUNS, LEASE).unwrap() {
        let step = e.complete_maintenance(&claim.fence).unwrap();
        removed.extend(step.items);
        if !step.more {
            break;
        }
    }
    assert_eq!(removed, ["r1", "r2"]);

    // r4 makes r3 due under the rule; the job waits for its interval.
    let run = e.submit(&plan, &request("r4")).unwrap();
    finish(&mut e, &worker, &run, &[]);
    assert_eq!(e.claim_maintenance(&worker, RUNS, LEASE).unwrap(), None);
    assert_eq!(e.due_now(RUNS).unwrap(), RUNS);
    assert_eq!(e.due_now(RUNS).unwrap(), Vec::new(), "already due");
    let claim = e
        .claim_maintenance(&worker, RUNS, LEASE)
        .unwrap()
        .expect("due now");
    let mut removed = Vec::new();
    let mut fence = claim.fence;
    loop {
        let step = e.complete_maintenance(&fence).unwrap();
        removed.extend(step.items);
        if !step.more {
            break;
        }
        fence = e
            .claim_maintenance(&worker, RUNS, LEASE)
            .unwrap()
            .expect("more")
            .fence;
    }
    assert_eq!(removed, ["r3"]);

    // An idle registration past the idle age: rehearsed, then still there.
    let idle = e.register_worker("idle", "host").unwrap();
    h.controls
        .advance(crate::maintenance::DEFAULT_WORKER_IDLE_MS + SLACK);
    let (reaped, truncated) = e
        .rehearse_maintenance(MaintenanceKind::WorkersReap)
        .unwrap()
        .unwrap();
    assert!(reaped.contains(&idle) && !reaped.contains(&worker) && !truncated);
    assert!(e.worker(&idle).unwrap().is_some(), "the dry run reaped");
}
