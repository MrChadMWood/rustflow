use super::super::placement::{RetainedPlacementStatus, RuntimeCompatibility};
use super::*;
use flow_core::worker_policy::{
    DefinitionRevision, GroupScope, GroupSelector, Ineligible, Route, TaskGroup, TaskSelection,
    WorkerFacts,
};
use std::{
    cell::RefCell,
    collections::{BTreeMap, BTreeSet},
    sync::mpsc::{self, Receiver, Sender},
    thread,
};

const LOAD: &str = "pipeline.load";
const RACE_TIMEOUT: Duration = Duration::from_secs(10);

struct Contention {
    blocked: Sender<()>,
    committed: Receiver<()>,
}

thread_local! {
    static CLAIM_CONTENTION: RefCell<Option<Contention>> = const { RefCell::new(None) };
}

fn wait_for_policy_commit(_: i32) -> bool {
    CLAIM_CONTENTION.with(|state| {
        state.borrow_mut().take().is_some_and(|race| {
            race.blocked.send(()).is_ok() && race.committed.recv_timeout(RACE_TIMEOUT).is_ok()
        })
    })
}

fn labels<const N: usize>(values: [&str; N]) -> BTreeSet<String> {
    values.map(str::to_owned).into()
}

fn bound(store: &mut SqliteTaskStore, instance: &str) -> Invocation {
    let invocation = Invocation {
        id: InvocationId {
            run: "one-run".into(),
            revision: "run-v1".into(),
            task: instance.into(),
        },
        definition: blob_digest(b"pipeline.load executable v1"),
        inputs: blob_digest(instance.as_bytes()),
        output_contract: blob_digest(b"output contract"),
        loss_policy: LossPolicy::Hold,
    };
    store.submit_placed(&invocation, &binding()).unwrap();
    invocation
}

fn binding() -> TaskPlacement {
    TaskPlacement {
        task: LOAD.into(),
        capabilities: labels(["executor:python"]),
    }
}

fn snapshot(worker: &str, definition: &str) -> PolicySnapshot {
    let group = GroupSelector {
        name: "loading".into(),
        scope: GroupScope::Direct,
    };
    PolicySnapshot {
        tasks: labels([LOAD]),
        groups: BTreeMap::from([(
            group.name.clone(),
            TaskGroup {
                tasks: labels([LOAD]),
                ..TaskGroup::default()
            },
        )]),
        group_routes: vec![(
            group.clone(),
            Route {
                pools: Some(labels(["loaders"])),
                ..Route::default()
            },
        )],
        workers: BTreeMap::from([(
            worker.into(),
            WorkerFacts {
                slot: "loader".into(),
                supported: BTreeSet::from([DefinitionRevision {
                    task: LOAD.into(),
                    revision: definition.into(),
                }]),
                capabilities: labels(["executor:python"]),
                pools: labels(["loaders"]),
                allow: Some(TaskSelection {
                    groups: BTreeSet::from([group]),
                    ..TaskSelection::default()
                }),
                ..WorkerFacts::default()
            },
        )]),
        ..PolicySnapshot::default()
    }
}

fn recorded_policy(store: &SqliteTaskStore, attempt: &str) -> Option<i64> {
    store
        .conn
        .query_row(
            "SELECT placement_revision FROM attempt WHERE id = ?1",
            [attempt],
            |r| r.get(0),
        )
        .unwrap()
}

fn assert_not_dispatched(store: &SqliteTaskStore, invocation: &InvocationId) {
    let (state, epoch, attempts) = store.conn.query_row(
        "SELECT state, epoch, (SELECT count(*) FROM attempt WHERE (run, revision, task) = (?1, ?2, ?3))
         FROM invocation WHERE (run, revision, task) = (?1, ?2, ?3)",
        params![invocation.run, invocation.revision, invocation.task],
        |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?, r.get::<_, i64>(2)?)),
    ).unwrap();
    assert_eq!((state.as_str(), epoch, attempts), ("ready", 0, 0));
}

#[test]
fn retained_explanation_matches_claim_policy_without_dispatching() {
    let scratch = Scratch::new("retained-placement");
    let path = scratch.path().join("tasks.db");
    let mut writer = SqliteTaskStore::initialize(&path, "deployment").unwrap();
    let worker = writer.register_worker("loader").unwrap();
    let other = writer.register_worker("loader").unwrap();
    let task = bound(&mut writer, "mapped-instance");
    let unbound = submit(&mut writer, LOAD, LossPolicy::Hold);
    let reader = SqliteTaskStore::open_read_only(&path).unwrap();
    let explain = |id: &InvocationId, worker: &str| {
        reader
            .explain_retained_placement(id, worker)
            .unwrap()
            .unwrap()
    };

    let mut wrong_revision = task.id.clone();
    wrong_revision.revision = "never-submitted".into();
    assert_eq!(
        reader
            .explain_retained_placement(&wrong_revision, &worker)
            .unwrap(),
        None
    );
    assert!(matches!(
        reader.explain_retained_placement(&task.id, "loader"),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    let mut invalid = task.id.clone();
    invalid.revision.clear();
    for (id, incarnation) in [(&invalid, worker.as_str()), (&task.id, "")] {
        assert!(matches!(
            reader.explain_retained_placement(id, incarnation),
            Err(CommandError::Rejected(Rejection::Invalid))
        ));
    }
    let initial = explain(&task.id, &worker);
    assert_eq!(initial.placement_revision, None);
    assert_eq!(initial.policy, RetainedPlacementStatus::Unconfigured);
    assert_eq!(initial.runtime, RuntimeCompatibility::Unknown);

    let mut bad = snapshot(&worker, &blob_digest(b"different executable"));
    bad.workers.get_mut(&worker).unwrap().capabilities.clear();
    bad.group_routes[0].1.pools = Some(labels(["other-pool"]));
    let v1 = writer.activate_placement(None, &bad).unwrap();
    let report = explain(&task.id, &worker);
    assert_eq!(report.placement_revision, Some(v1));
    assert_eq!(report.runtime, RuntimeCompatibility::Unknown);
    let reasons = PlacementDenial::Incompatible(vec![
        Ineligible::UnsupportedRevision,
        Ineligible::PoolMismatch,
        Ineligible::MissingCapability("executor:python".into()),
    ]);
    assert_eq!(
        report.policy,
        RetainedPlacementStatus::Denied(reasons.clone())
    );
    assert!(matches!(writer.claim(&task.id, &worker, 60_000),
        Err(CommandError::PlacementDenied(denial)) if denial == reasons));
    assert_eq!(
        explain(&task.id, &other).policy,
        RetainedPlacementStatus::Denied(PlacementDenial::WorkerNotAccepted)
    );
    assert_eq!(
        explain(&unbound.id, &worker).policy,
        RetainedPlacementStatus::Denied(PlacementDenial::UnboundInvocation)
    );

    let v2 = writer
        .activate_placement(Some(v1), &snapshot(&other, &task.definition))
        .unwrap();
    let report = explain(&task.id, &other);
    assert_eq!(report.deployment, *writer.deployment());
    assert_eq!(report.invocation, task.id);
    assert_eq!(report.definition, task.definition);
    assert_eq!(report.worker_incarnation, other);
    assert_eq!(report.worker_slot, "loader");
    assert_eq!(report.placement_revision, Some(v2));
    assert_eq!(report.policy, RetainedPlacementStatus::Compatible);
    assert_eq!(report.runtime, RuntimeCompatibility::Unknown);
    assert_eq!(
        explain(&task.id, &worker).policy,
        RetainedPlacementStatus::Denied(PlacementDenial::WorkerNotAccepted)
    );
    assert_not_dispatched(&reader, &task.id);
    assert_not_dispatched(&reader, &unbound.id);
    let admitted = writer.claim(&task.id, &other, 60_000).unwrap().unwrap();
    assert_eq!(recorded_policy(&reader, &admitted.fence.attempt), Some(v2));
    // The result does not depend on readiness or the existence of an attempt.
    assert_eq!(explain(&task.id, &other), report);

    for sql in ["UPDATE deployment SET active = 0", "DELETE FROM deployment"] {
        writer.conn.execute(sql, []).unwrap();
        assert!(matches!(
            reader.explain_retained_placement(&task.id, &other),
            Err(CommandError::Rejected(Rejection::Inactive))
        ));
    }
}

#[test]
fn retained_explanation_unpinned_slot_replacement_is_not_runtime_evidence() {
    let scratch = Scratch::new("retained-placement-incarnation");
    let path = scratch.path().join("tasks.db");
    let mut writer = SqliteTaskStore::initialize(&path, "deployment").unwrap();
    let mut foreign =
        SqliteTaskStore::initialize(&scratch.path().join("foreign.db"), "deployment").unwrap();
    let old = writer.register_worker("loader").unwrap();
    let external = foreign.register_worker("loader").unwrap();
    let invocation = bound(&mut writer, "mapped-instance");
    let v1 = writer
        .activate_placement(None, &snapshot(&old, &invocation.definition))
        .unwrap();
    let reader = SqliteTaskStore::open_read_only(&path).unwrap();

    let replacement = writer.register_worker("loader").unwrap();
    let v2 = writer
        .activate_placement(Some(v1), &snapshot(&replacement, &invocation.definition))
        .unwrap();
    for (incarnation, policy) in [
        (
            &old,
            RetainedPlacementStatus::Denied(PlacementDenial::WorkerNotAccepted),
        ),
        (&replacement, RetainedPlacementStatus::Compatible),
    ] {
        let report = reader
            .explain_retained_placement(&invocation.id, incarnation)
            .unwrap()
            .unwrap();
        assert_eq!(report.worker_incarnation, *incarnation);
        assert_eq!(report.worker_slot, "loader");
        assert_eq!(report.placement_revision, Some(v2));
        assert_eq!(report.policy, policy);
        assert_eq!(report.runtime, RuntimeCompatibility::Unknown);
    }
    assert!(matches!(
        reader.explain_retained_placement(&invocation.id, &external),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert_not_dispatched(&reader, &invocation.id);
}

#[test]
fn retained_explanation_keeps_one_snapshot_across_policy_commit() {
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization};

    let scratch = Scratch::new("retained-placement-snapshot");
    let path = scratch.path().join("tasks.db");
    let mut writer = SqliteTaskStore::initialize(&path, "deployment").unwrap();
    let worker = writer.register_worker("loader").unwrap();
    let task = bound(&mut writer, "mapped-instance");
    let mut policy = snapshot(&worker, &task.definition);
    let v1 = writer.activate_placement(None, &policy).unwrap();
    policy.groups.get_mut("loading").unwrap().tasks.clear();
    let reader = SqliteTaskStore::open_read_only(&path).unwrap();
    let (before_head, entered) = mpsc::channel();
    let (committed, after_commit) = mpsc::channel();
    let mut before_head = Some((before_head, after_commit));
    reader
        .conn
        .authorizer(Some(move |context: AuthContext<'_>| {
            if matches!(
                context.action,
                AuthAction::Read {
                    table_name: "placement_policy",
                    ..
                }
            ) && let Some((before_head, after_commit)) = before_head.take()
                && (before_head.send(()).is_err()
                    || after_commit.recv_timeout(RACE_TIMEOUT).is_err())
            {
                return Authorization::Deny;
            }
            Authorization::Allow
        }))
        .unwrap();
    let (observed, v2) = thread::scope(|scope| {
        let edit = scope.spawn(move || {
            entered.recv_timeout(RACE_TIMEOUT).unwrap();
            let v2 = writer.activate_placement(Some(v1), &policy).unwrap();
            committed.send(()).unwrap();
            v2
        });
        let observed = reader
            .explain_retained_placement(&task.id, &worker)
            .unwrap()
            .unwrap();
        (observed, edit.join().unwrap())
    });
    assert_eq!(observed.placement_revision, Some(v1));
    assert_eq!(observed.policy, RetainedPlacementStatus::Compatible);
    let fresh = reader
        .explain_retained_placement(&task.id, &worker)
        .unwrap()
        .unwrap();
    assert_eq!(fresh.placement_revision, Some(v2));
    assert_eq!(
        fresh.policy,
        RetainedPlacementStatus::Denied(PlacementDenial::Incompatible(vec![
            Ineligible::OutsideAllowList,
        ]))
    );
    assert_not_dispatched(&reader, &task.id);
}

#[test]
fn configured_claim_requires_the_bound_definition_and_accepted_incarnation() {
    let scratch = Scratch::new("native-placement");
    let path = scratch.path().join("tasks.db");
    let mut admin = SqliteTaskStore::initialize(&path, "deployment").unwrap();
    let mut scheduler = SqliteTaskStore::open(&path).unwrap();
    let worker = scheduler.register_worker("loader").unwrap();
    let other_incarnation = scheduler.register_worker("loader").unwrap();
    let unconfigured = submit(&mut admin, "unconfigured", LossPolicy::Hold);
    let unbound = submit(&mut admin, LOAD, LossPolicy::Hold);
    let unrestricted = scheduler
        .claim(&unconfigured.id, &worker, 60_000)
        .unwrap()
        .unwrap();
    assert_eq!(recorded_policy(&admin, &unrestricted.fence.attempt), None);

    let a = bound(&mut admin, "mapped-0");
    let b = bound(&mut admin, "mapped-1");
    assert_eq!(a.definition, b.definition);
    assert_ne!(a.inputs, b.inputs);
    assert!(matches!(
        admin.submit(&a),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        admin.submit_placed(
            &a,
            &TaskPlacement {
                capabilities: BTreeSet::new(),
                ..binding()
            }
        ),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));

    let mut policy = snapshot(&worker, &blob_digest(b"unsupported executable"));
    policy
        .workers
        .get_mut(&worker)
        .unwrap()
        .capabilities
        .clear();
    policy.group_routes[0].1.pools = Some(labels(["other-pool"]));
    let v1 = admin.activate_placement(None, &policy).unwrap();
    assert!(matches!(
        scheduler.claim(&a.id, &other_incarnation, 60_000),
        Err(CommandError::PlacementDenied(
            PlacementDenial::WorkerNotAccepted
        ))
    ));
    assert!(matches!(
        scheduler.claim(&unbound.id, &worker, 60_000),
        Err(CommandError::PlacementDenied(
            PlacementDenial::UnboundInvocation
        ))
    ));
    let denial = scheduler.claim(&a.id, &worker, 60_000).unwrap_err();
    assert!(
        matches!(denial, CommandError::PlacementDenied(PlacementDenial::Incompatible(reasons)) if reasons == [
            Ineligible::UnsupportedRevision, Ineligible::PoolMismatch, Ineligible::MissingCapability("executor:python".into())
        ])
    );
    assert_not_dispatched(&scheduler, &a.id);
    assert_not_dispatched(&scheduler, &unbound.id);

    let good = snapshot(&worker, &a.definition);
    let v2 = admin.activate_placement(Some(v1), &good).unwrap();
    assert!(matches!(
        admin.activate_placement(Some(v1), &policy),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        admin.activate_placement(None, &PolicySnapshot::default()),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    let mut duplicate_slot = good.clone();
    duplicate_slot
        .workers
        .insert(other_incarnation.clone(), good.workers[&worker].clone());
    assert!(matches!(
        admin.activate_placement(Some(v2), &duplicate_slot),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));
    let mut spoofed_slot = good.clone();
    spoofed_slot.workers.get_mut(&worker).unwrap().slot = "unregistered-slot".into();
    assert!(matches!(
        admin.activate_placement(Some(v2), &spoofed_slot),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));
    let mut bad_group = good.clone();
    bad_group.groups.clear();
    assert!(matches!(
        admin.activate_placement(Some(v2), &bad_group),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));

    let admitted_a = scheduler.claim(&a.id, &worker, 60_000).unwrap().unwrap();
    assert_eq!(admitted_a.invocation, a);
    assert_eq!(admitted_a.fence.epoch, 1);
    assert_eq!(
        recorded_policy(&scheduler, &admitted_a.fence.attempt),
        Some(v2)
    );
    // An explicit atomic replacement removes the old incarnation for new claims.
    let v3 = admin
        .activate_placement(Some(v2), &snapshot(&other_incarnation, &a.definition))
        .unwrap();
    assert!(matches!(
        scheduler.claim(&b.id, &worker, 60_000),
        Err(CommandError::PlacementDenied(
            PlacementDenial::WorkerNotAccepted
        ))
    ));
    let admitted_b = scheduler
        .claim(&b.id, &other_incarnation, 60_000)
        .unwrap()
        .unwrap();
    assert_eq!(admitted_b.invocation, b);
    assert_eq!(
        recorded_policy(&scheduler, &admitted_b.fence.attempt),
        Some(v3)
    );
    let request = completion(admitted_a, "old-slot-completes");
    assert_eq!(scheduler.complete(&request).unwrap().completion, request);
    let c = bound(&mut admin, "mapped-2");
    admin
        .activate_placement(Some(v3), &PolicySnapshot::default())
        .unwrap();
    assert!(matches!(
        scheduler.claim(&c.id, &other_incarnation, 60_000),
        Err(CommandError::PlacementDenied(
            PlacementDenial::WorkerNotAccepted
        ))
    ));
    assert_not_dispatched(&scheduler, &c.id);
}

#[test]
fn policy_edit_races_real_claim_and_preserves_admitted_completion() {
    let scratch = Scratch::new("native-placement-race");
    let path = scratch.path().join("tasks.db");
    let mut admin = SqliteTaskStore::initialize(&path, "deployment").unwrap();
    let mut claimer = SqliteTaskStore::open(&path).unwrap();
    let worker = claimer.register_worker("loader").unwrap();
    let prior = bound(&mut admin, "before-edit");
    let racing = bound(&mut admin, "racing-edit");
    let queued = bound(&mut admin, "after-edit");
    let mut policy = snapshot(&worker, &prior.definition);
    let v1 = admin.activate_placement(None, &policy).unwrap();
    let prior_claim = claimer.claim(&prior.id, &worker, 60_000).unwrap().unwrap();
    assert_eq!(prior_claim.invocation, prior);

    // Change only membership; worker facts, input pins, and definition stay the same.
    policy.groups.get_mut("loading").unwrap().tasks.clear();
    let (editing, edit_in_flight) = mpsc::channel();
    let (blocked, claim_is_blocked) = mpsc::channel();
    let (edit_committed, committed) = mpsc::channel();
    // Pause the real activation at commit, holding the SQLite writer lock.
    // The competing claim must actually encounter BUSY before the edit commits.
    admin
        .conn
        .commit_hook(Some(move || {
            editing.send(()).is_err() || claim_is_blocked.recv_timeout(RACE_TIMEOUT).is_err()
        }))
        .unwrap();
    let (raced, v2) = thread::scope(|scope| {
        let edit = scope.spawn(|| {
            let result = admin.activate_placement(Some(v1), &policy);
            let _ = edit_committed.send(());
            result
        });
        edit_in_flight.recv_timeout(RACE_TIMEOUT).unwrap();
        CLAIM_CONTENTION.with(|state| state.replace(Some(Contention { blocked, committed })));
        claimer
            .conn
            .busy_handler(Some(wait_for_policy_commit))
            .unwrap();
        let raced = claimer.claim(&racing.id, &worker, 60_000);
        (raced, edit.join().unwrap().unwrap())
    });
    admin.conn.commit_hook(None::<fn() -> bool>).unwrap();
    claimer.conn.busy_timeout(Duration::from_secs(5)).unwrap();
    assert!(v2 > v1);
    assert!(
        matches!(raced, Err(CommandError::PlacementDenied(PlacementDenial::Incompatible(reasons)))
        if reasons == [Ineligible::OutsideAllowList])
    );
    assert_not_dispatched(&admin, &racing.id);
    assert!(matches!(claimer.claim(&queued.id, &worker, 60_000),
        Err(CommandError::PlacementDenied(PlacementDenial::Incompatible(reasons))) if reasons == [Ineligible::OutsideAllowList]));
    assert_not_dispatched(&claimer, &queued.id);
    let request = completion(prior_claim, "previously-admitted");
    assert_eq!(claimer.complete(&request).unwrap().completion, request);
    assert_eq!(recorded_policy(&claimer, &request.fence.attempt), Some(v1));

    // The same invocation, requirements and worker qualify after membership is restored.
    policy
        .groups
        .get_mut("loading")
        .unwrap()
        .tasks
        .insert(LOAD.into());
    let v3 = admin.activate_placement(Some(v2), &policy).unwrap();
    let mut reopened = SqliteTaskStore::open(&path).unwrap();
    let admission = reopened
        .claim(&queued.id, &worker, 60_000)
        .unwrap()
        .unwrap();
    assert_eq!(admission.invocation, queued);
    assert_eq!(admission.fence.epoch, 1);
    assert_eq!(
        recorded_policy(&reopened, &admission.fence.attempt),
        Some(v3)
    );
}
