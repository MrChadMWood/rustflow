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
        runtime: None,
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
    assert_eq!(initial.runtime, RuntimeCompatibility::NotRequired);

    let mut bad = snapshot(&worker, &blob_digest(b"different executable"));
    bad.workers.get_mut(&worker).unwrap().capabilities.clear();
    bad.group_routes[0].1.pools = Some(labels(["other-pool"]));
    let v1 = writer.activate_placement(None, &bad).unwrap();
    let report = explain(&task.id, &worker);
    assert_eq!(report.placement_revision, Some(v1));
    assert_eq!(report.runtime, RuntimeCompatibility::NotRequired);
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
    assert_eq!(report.runtime, RuntimeCompatibility::NotRequired);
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
        assert_eq!(report.runtime, RuntimeCompatibility::NotRequired);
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
                runtime: None,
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

#[test]
fn regrouping_held_write_preserves_exact_once_recovery_authority() {
    use flow_model::{
        native_dispatch_gate::DispatchGate,
        native_hold::HoldReason,
        native_repeat::RepeatRisk,
        once_recovery::{OnceRecoveryAction, OnceRecoveryRequest},
        protected_admission::{StableKey, WriteScope, WriteSet},
    };

    let scratch = Scratch::new("held-placement");
    let path = scratch.path().join("tasks.db");
    let mut admin = SqliteTaskStore::initialize(&path, "deployment").unwrap();
    let mut worker = SqliteTaskStore::open(&path).unwrap();
    let old = admin.register_worker("loader").unwrap();
    let new = admin.register_worker("recovery-loader").unwrap();
    let stale = admin.register_worker("stale-loader").unwrap();
    let key = |value| StableKey::new(value).unwrap();
    let writes = WriteSet::new(
        key("deployment"),
        &[WriteScope::Asset {
            asset: key("orders"),
            partition: Some(key("partition-1")),
        }],
    )
    .unwrap();
    let original = Invocation {
        id: InvocationId {
            run: "original".into(),
            revision: "v1".into(),
            task: "write".into(),
        },
        definition: blob_digest(b"pipeline.load executable"),
        inputs: blob_digest(b"exact inputs"),
        output_contract: blob_digest(b"output contract"),
        loss_policy: LossPolicy::Hold,
    };
    let mut replacement = original.clone();
    replacement.id.run = "exact-replacement".into();
    let mut unselected = original.clone();
    unselected.id.run = "unselected-repeat".into();
    let placement = binding().encode_for_submit().unwrap();
    // Use the native submission seam to compose the two immutable pins.
    // Public placed submission cannot attach a protected admission.
    for inv in [&original, &replacement, &unselected] {
        admin
            .submit_bound(
                inv,
                Some(&placement),
                &[],
                Some(&writes),
                None,
                Some(super::super::placement::CompletionPin::Once { gated: true }),
            )
            .unwrap();
    }

    const ORDINARY: &str = "pipeline.observe";
    let ordinary = Invocation {
        id: InvocationId {
            task: "observe".into(),
            ..original.id.clone()
        },
        definition: blob_digest(b"pipeline.observe executable"),
        loss_policy: LossPolicy::RetrySafe,
        ..original.clone()
    };
    admin
        .submit_placed(
            &ordinary,
            &TaskPlacement {
                runtime: None,
                task: ORDINARY.into(),
                ..binding()
            },
        )
        .unwrap();
    let new_group = GroupSelector {
        name: "recovery-loading".into(),
        scope: GroupScope::Direct,
    };
    let mut policy = snapshot(&old, &original.definition);
    policy.tasks.insert(ORDINARY.into());
    policy.groups.insert(
        new_group.name.clone(),
        TaskGroup {
            tasks: labels([ORDINARY]),
            ..TaskGroup::default()
        },
    );
    policy.group_routes.push((
        new_group.clone(),
        Route {
            pools: Some(labels(["recovery-loaders"])),
            ..Route::default()
        },
    ));
    let mut facts = policy.workers[&old].clone();
    facts.slot = "recovery-loader".into();
    facts.pools = labels(["recovery-loaders"]);
    facts.allow.as_mut().unwrap().groups = BTreeSet::from([new_group.clone()]);
    facts.supported.insert(DefinitionRevision {
        task: ORDINARY.into(),
        revision: ordinary.definition.clone(),
    });
    policy.workers.insert(new.clone(), facts);
    let mut stale_facts = policy.workers[&old].clone();
    stale_facts.slot = "stale-loader".into();
    stale_facts.supported = BTreeSet::from([DefinitionRevision {
        task: LOAD.into(),
        revision: blob_digest(b"earlier pipeline.load executable"),
    }]);
    policy.workers.insert(stale.clone(), stale_facts);
    let v1 = admin.activate_placement(None, &policy).unwrap();
    assert!(matches!(
        worker.reserve_gated_once(&original.id, &stale, 60_000),
        Err(CommandError::PlacementDenied(PlacementDenial::Incompatible(reasons)))
            if reasons == [Ineligible::UnsupportedRevision]
    ));
    assert_not_dispatched(&worker, &original.id);
    let charges = worker
        .conn
        .query_row(
            "SELECT highwater, (SELECT count(*) FROM write_reservation),
                (SELECT count(*) FROM once_guard), (SELECT count(*) FROM protected_key)
         FROM write_generation",
            [],
            |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, i64>(2)?,
                    row.get::<_, i64>(3)?,
                ))
            },
        )
        .unwrap();
    assert_eq!(charges, (0, 0, 0, 0));
    let before_move = worker.reserve_gated_once(&original.id, &new, 60_000);
    assert!(matches!(
        before_move,
        Err(CommandError::PlacementDenied(PlacementDenial::Incompatible(ref reasons)))
            if reasons.contains(&Ineligible::PoolMismatch)
                && reasons.contains(&Ineligible::OutsideAllowList)
    ));
    assert_not_dispatched(&worker, &original.id);
    let first = worker
        .reserve_gated_once(&original.id, &old, 60_000)
        .unwrap()
        .unwrap();
    assert_eq!(recorded_policy(&admin, &first.attempt), Some(v1));
    assert!(worker.authorize_gated_dispatch(&first).unwrap());
    // Expire only the fixture lease; use native recovery to create the hold.
    admin
        .conn
        .execute(
            "UPDATE attempt SET deadline = 0 WHERE id = ?1",
            [&first.attempt],
        )
        .unwrap();
    assert_eq!(admin.recover_expired(&original.id).unwrap(), Recovery::Held);
    let hold = worker.inspect_hold(&original.id).unwrap().unwrap();
    assert_eq!(hold.summary.attempt, first.attempt);
    assert_eq!(hold.summary.epoch, first.epoch);
    assert_eq!(hold.summary.reason, HoldReason::PriorDispatchUnresolved);
    assert_eq!(hold.writes, writes);

    // Relocate the task by membership only: definitions, workers, pools and
    // the underlying invocation/guard identities are unchanged.
    assert!(policy.groups.get_mut("loading").unwrap().tasks.remove(LOAD));
    assert!(
        policy
            .groups
            .get_mut(&new_group.name)
            .unwrap()
            .tasks
            .insert(LOAD.into())
    );
    let v2 = admin.activate_placement(Some(v1), &policy).unwrap();
    assert!(v2 > v1);
    let report = worker
        .explain_retained_placement(&original.id, &new)
        .unwrap()
        .unwrap();
    assert_eq!(report.placement_revision, Some(v2));
    assert_eq!(report.definition, original.definition);
    assert_eq!(report.policy, RetainedPlacementStatus::Compatible);
    let still_blocked = |worker: &mut SqliteTaskStore| {
        for inv in [&original, &replacement, &unselected] {
            assert!(worker.claim(&inv.id, &new, 60_000).unwrap().is_none());
            assert!(
                worker
                    .reserve_gated_once(&inv.id, &new, 60_000)
                    .unwrap()
                    .is_none()
            );
        }
        assert_not_dispatched(worker, &replacement.id);
        assert_not_dispatched(worker, &unselected.id);
        assert_eq!(
            worker.inspect_hold(&original.id).unwrap().as_ref(),
            Some(&hold)
        );
    };
    still_blocked(&mut worker);
    let ordinary_claim = worker.claim(&ordinary.id, &new, 60_000).unwrap().unwrap();
    assert_eq!(ordinary_claim.invocation, ordinary);
    assert_eq!(
        recorded_policy(&worker, &ordinary_claim.fence.attempt),
        Some(v2)
    );
    let request = completion(ordinary_claim, "ordinary-completed-during-hold");
    assert_eq!(worker.complete(&request).unwrap().completion, request);

    let decision = OnceRecoveryRequest {
        authority: admin.deployment().clone(),
        original: hold.clone(),
        replacement: replacement.id.clone(),
        actor: key("operator"),
        reason: key("reviewed-possible-repeat"),
        action: OnceRecoveryAction::DeliberateRepeat {
            risk: RepeatRisk::AcceptPossibleOverlapAndDuplicateEffects,
        },
    };
    assert!(
        worker
            .reserve_once_recovery(&decision, &new, 60_000)
            .unwrap()
            .is_none()
    );
    let mut stale = decision.clone();
    stale.original.summary.attempt = "different-attempt".into();
    assert!(matches!(
        admin.record_once_recovery(&stale),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert_eq!(worker.lookup_once_recovery(&original.id).unwrap(), None);
    assert!(admin.record_once_recovery(&decision).unwrap());
    let mut changed = decision.clone();
    changed.replacement = unselected.id.clone();
    assert!(matches!(
        worker.reserve_once_recovery(&changed, &new, 60_000),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        worker.reserve_once_recovery(&decision, &old, 60_000),
        Err(CommandError::PlacementDenied(PlacementDenial::Incompatible(ref reasons)))
            if reasons.contains(&Ineligible::PoolMismatch)
                && reasons.contains(&Ineligible::OutsideAllowList)
    ));
    still_blocked(&mut worker);

    let next = worker
        .reserve_once_recovery(&decision, &new, 60_000)
        .unwrap()
        .unwrap();
    assert_eq!(next.invocation, replacement.id);
    assert_eq!(next.worker_incarnation, new);
    assert_eq!(next.epoch, 1);
    assert_ne!(next.attempt, first.attempt);
    assert_eq!(recorded_policy(&worker, &next.attempt), Some(v2));
    assert_eq!(
        dispatch_gate::gate(&worker.conn, &next.attempt).unwrap(),
        Some(DispatchGate::Reserved)
    );
    let recovered = Completion {
        fence: next.clone(),
        commit: "exact-replacement-completed".into(),
        status: OutcomeStatus::Succeeded,
        outcome: blob_digest(b"replacement outcome"),
    };
    assert!(matches!(
        worker.complete(&recovered),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(
        admin
            .reserve_once_recovery(&decision, &new, 60_000)
            .unwrap()
            .is_none()
    );
    assert!(worker.authorize_gated_dispatch(&next).unwrap());
    assert!(!worker.authorize_gated_dispatch(&next).unwrap());
    assert_eq!(worker.complete(&recovered).unwrap().completion, recovered);
    assert!(worker.inspect_hold(&original.id).unwrap().is_none());
    assert_eq!(
        worker.lookup_once_recovery(&original.id).unwrap(),
        Some(decision)
    );
    assert_eq!(recorded_policy(&worker, &first.attempt), Some(v1));
    let guard: (String, String, String) = worker
        .conn
        .query_row("SELECT asset, slice, attempt FROM once_guard", [], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?))
        })
        .unwrap();
    assert_eq!(
        guard,
        ("orders".into(), "partition-1".into(), first.attempt)
    );
    assert!(
        worker
            .reserve_gated_once(&original.id, &new, 60_000)
            .unwrap()
            .is_none()
    );
    assert!(
        worker
            .reserve_gated_once(&unselected.id, &new, 60_000)
            .unwrap()
            .is_none()
    );
    assert_not_dispatched(&worker, &unselected.id);
}

mod route_claim;
