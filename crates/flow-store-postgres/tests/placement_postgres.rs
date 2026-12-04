use std::{
    collections::{BTreeMap, BTreeSet},
    thread,
    time::{Duration, Instant},
};

use flow_core::worker_policy::{
    DefinitionRevision, GroupScope, GroupSelector, Ineligible, Route, TaskGroup, TaskSelection,
    WorkerFacts,
};
use flow_model::native_task::{
    Completion, Deployment, Invocation, InvocationId, LossPolicy, OutcomeStatus, Rejection,
    TaskCommands,
};
use flow_store::native_task::{RetainedPlacementStatus, RuntimeCompatibility};
use flow_store_postgres::{Error, PlacementDenial, PolicySnapshot, PostgresTasks, TaskPlacement};
use postgres::{Client, Config, NoTls};

const TASK: &str = "pipeline.load";

fn client(url: &str) -> Client {
    let mut config = url.parse::<Config>().unwrap();
    config.connect_timeout(Duration::from_secs(5));
    config.options("-c statement_timeout=15000 -c idle_in_transaction_session_timeout=20000");
    config.connect(NoTls).unwrap()
}

fn pid(client: &mut Client) -> i32 {
    client
        .query_one("SELECT pg_backend_pid()", &[])
        .unwrap()
        .get(0)
}

fn wait_blocked(observer: &mut Client, waiter: i32, blocker: i32) {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if observer
            .query_one(
                "SELECT $2 = ANY(pg_blocking_pids($1))",
                &[&waiter, &blocker],
            )
            .unwrap()
            .get(0)
        {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "backend {waiter} did not wait on {blocker}"
        );
        thread::sleep(Duration::from_millis(10));
    }
}

fn labels<const N: usize>(values: [&str; N]) -> BTreeSet<String> {
    values.map(str::to_owned).into()
}

fn invocation(instance: &str, coordinate: char) -> Invocation {
    Invocation {
        id: InvocationId {
            run: "run".into(),
            revision: "run-revision".into(),
            task: instance.into(),
        },
        definition: digest('a'),
        inputs: digest(coordinate),
        output_contract: digest('c'),
        loss_policy: LossPolicy::Hold,
    }
}

fn digest(byte: char) -> String {
    format!("sha256:{}", byte.to_string().repeat(64))
}

fn policy(worker: &str, definition: String) -> PolicySnapshot {
    let group = GroupSelector {
        name: "loading".into(),
        scope: GroupScope::Direct,
    };
    PolicySnapshot {
        tasks: labels([TASK]),
        groups: BTreeMap::from([(
            group.name.clone(),
            TaskGroup {
                tasks: labels([TASK]),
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
                    task: TASK.into(),
                    revision: definition,
                }]),
                pools: labels(["loaders"]),
                capabilities: labels(["executor:python"]),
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

fn assert_ready_without_attempt(observer: &mut Client, task: &Invocation) {
    let row = observer
        .query_one(
            "SELECT state, epoch, (SELECT count(*) FROM flow_native_v1.attempt a
         WHERE (a.run, a.revision, a.task) = (i.run, i.revision, i.task))
         FROM flow_native_v1.invocation i WHERE (run, revision, task) = ($1, $2, $3)",
            &[&task.id.run, &task.id.revision, &task.id.task],
        )
        .unwrap();
    assert_eq!(row.get::<_, String>(0), "ready");
    assert_eq!(row.get::<_, i64>(1), 0);
    assert_eq!(row.get::<_, i64>(2), 0);
}

fn recorded_revision(observer: &mut Client, attempt: &str) -> Option<i64> {
    observer
        .query_one(
            "SELECT placement_revision FROM flow_native_v1.attempt WHERE id = $1",
            &[&attempt],
        )
        .unwrap()
        .get(0)
}

#[test]
#[ignore = "requires a fresh local PostgreSQL fixture; see native-task-postgres.md"]
fn accepted_placement_and_policy_edit_races() {
    let url = &std::env::var("RUSTFLOW_TEST_POSTGRES").expect("fresh disposable fixture URL");
    let deployment = Deployment {
        namespace: "placement-fixture".into(),
        incarnation: "one".into(),
    };
    let mut observer = client(url);
    PostgresTasks::initialize(&mut observer, &deployment).unwrap();
    let mut editor = client(url);
    let editor_pid = pid(&mut editor);
    let mut editor = PostgresTasks::attach(editor, deployment.clone()).unwrap();
    let mut locker = client(url);
    let locker_pid = pid(&mut locker);
    let mut claimer = client(url);
    let claim_pid = pid(&mut claimer);
    let mut claimer = PostgresTasks::attach(claimer, deployment.clone()).unwrap();
    let mut independent = PostgresTasks::attach(client(url), deployment.clone()).unwrap();
    let worker = claimer.register_worker("loader").unwrap();
    let unapproved = independent.register_worker("loader").unwrap();
    let mut reader = client(url);
    reader
        .batch_execute("SET default_transaction_read_only = on")
        .unwrap();
    let reader = PostgresTasks::attach(reader, deployment.clone()).unwrap();
    let explain = |id: &InvocationId, incarnation: &str| {
        reader
            .explain_retained_placement(id, incarnation)
            .unwrap()
            .unwrap()
    };
    let unconfigured = invocation("unconfigured", 'b');
    claimer.submit(&unconfigured).unwrap();
    let initial = explain(&unconfigured.id, &worker);
    assert_eq!(initial.placement_revision, None);
    assert_eq!(initial.policy, RetainedPlacementStatus::Unconfigured);
    assert_eq!(initial.runtime, RuntimeCompatibility::Unknown);
    assert_ready_without_attempt(&mut observer, &unconfigured);
    let grant = claimer
        .claim(&unconfigured.id, &worker, 60_000)
        .unwrap()
        .unwrap();
    assert_eq!(recorded_revision(&mut observer, &grant.fence.attempt), None);

    let binding = TaskPlacement {
        task: TASK.into(),
        capabilities: labels(["executor:python"]),
    };
    let hot = invocation("mapped-0", 'b');
    let other = invocation("mapped-1", 'd');
    let racing = invocation("mapped-2", 'e');
    let unbound = invocation(TASK, 'f');
    for task in [&hot, &other, &racing] {
        editor.submit_placed(task, &binding).unwrap();
    }
    editor.submit(&unbound).unwrap();
    assert!(matches!(
        editor.submit(&hot),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    editor.submit_placed(&hot, &binding).unwrap();

    let mut wrong_revision = hot.id.clone();
    wrong_revision.revision = "never-submitted".into();
    assert_eq!(
        reader
            .explain_retained_placement(&wrong_revision, &worker)
            .unwrap(),
        None
    );
    // The logical slot is shared by two registrations, but is not an incarnation.
    for id in [&hot.id, &wrong_revision] {
        assert!(matches!(
            reader.explain_retained_placement(id, "loader"),
            Err(Error::Rejected(Rejection::Stale))
        ));
    }
    let mut invalid = hot.id.clone();
    invalid.revision.clear();
    for (id, incarnation) in [(&invalid, worker.as_str()), (&hot.id, "")] {
        assert!(matches!(
            reader.explain_retained_placement(id, incarnation),
            Err(Error::Rejected(Rejection::Invalid))
        ));
    }

    let mut bad = policy(&worker, digest('e'));
    bad.group_routes[0].1.pools = Some(labels(["other-pool"]));
    bad.workers.get_mut(&worker).unwrap().capabilities.clear();
    let v1 = editor.activate_placement(None, &bad).unwrap();
    let reasons = PlacementDenial::Incompatible(vec![
        Ineligible::UnsupportedRevision,
        Ineligible::PoolMismatch,
        Ineligible::MissingCapability("executor:python".into()),
    ]);
    let report = explain(&hot.id, &worker);
    assert_eq!(report.placement_revision, Some(v1));
    assert_eq!(
        report.policy,
        RetainedPlacementStatus::Denied(reasons.clone())
    );
    assert_eq!(report.runtime, RuntimeCompatibility::Unknown);
    assert_eq!(
        explain(&hot.id, &unapproved).policy,
        RetainedPlacementStatus::Denied(PlacementDenial::WorkerNotAccepted)
    );
    assert_eq!(
        explain(&unbound.id, &worker).policy,
        RetainedPlacementStatus::Denied(PlacementDenial::UnboundInvocation)
    );
    assert!(matches!(
        claimer.claim(&hot.id, &unapproved, 60_000),
        Err(Error::PlacementDenied(PlacementDenial::WorkerNotAccepted))
    ));
    assert!(matches!(
        claimer.claim(&unbound.id, &worker, 60_000),
        Err(Error::PlacementDenied(PlacementDenial::UnboundInvocation))
    ));
    assert!(
        matches!(claimer.claim(&hot.id, &worker, 60_000), Err(Error::PlacementDenied(reason))
        if reason == reasons)
    );
    assert_ready_without_attempt(&mut observer, &unbound);
    assert_ready_without_attempt(&mut observer, &hot);

    let good = policy(&worker, hot.definition.clone());
    let mut duplicate = good.clone();
    duplicate
        .workers
        .insert(unapproved, good.workers[&worker].clone());
    assert!(matches!(
        editor.activate_placement(Some(v1), &duplicate),
        Err(Error::Rejected(Rejection::Invalid))
    ));
    let v2 = editor.activate_placement(Some(v1), &good).unwrap();
    assert!(matches!(
        editor.activate_placement(Some(v1), &bad),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    let compatible = explain(&hot.id, &worker);
    assert_eq!(compatible.deployment, deployment);
    assert_eq!(compatible.invocation, hot.id);
    assert_eq!(compatible.definition, hot.definition);
    assert_eq!(compatible.worker_incarnation, worker);
    assert_eq!(compatible.worker_slot, "loader");
    assert_eq!(compatible.placement_revision, Some(v2));
    assert_eq!(compatible.policy, RetainedPlacementStatus::Compatible);
    assert_eq!(compatible.runtime, RuntimeCompatibility::Unknown);
    assert_ready_without_attempt(&mut observer, &hot);

    // Claim wins: pin the hot invocation, wait for the real claim to take the
    // shared policy lock, and show a separate configured claim can still commit.
    let mut hold = locker.transaction().unwrap();
    hold.query_one("SELECT 1 FROM flow_native_v1.invocation WHERE (run, revision, task) = ($1, $2, $3) FOR UPDATE",
        &[&hot.id.run, &hot.id.revision, &hot.id.task]).unwrap();
    let mut narrowed = good.clone();
    narrowed.groups.get_mut("loading").unwrap().tasks.clear();
    let (prior, v3) = thread::scope(|scope| {
        let claim = scope.spawn(|| claimer.claim(&hot.id, &worker, 60_000));
        wait_blocked(&mut observer, claim_pid, locker_pid);
        let parallel = independent
            .claim(&other.id, &worker, 60_000)
            .unwrap()
            .unwrap();
        assert_eq!(parallel.invocation, other);
        assert_eq!(
            recorded_revision(&mut observer, &parallel.fence.attempt),
            Some(v2)
        );
        let edit = scope.spawn(|| editor.activate_placement(Some(v2), &narrowed));
        wait_blocked(&mut observer, editor_pid, claim_pid);
        hold.commit().unwrap();
        (
            claim.join().unwrap().unwrap().unwrap(),
            edit.join().unwrap().unwrap(),
        )
    });
    assert_eq!(prior.invocation, hot);
    assert_eq!(
        recorded_revision(&mut observer, &prior.fence.attempt),
        Some(v2)
    );
    let request = Completion {
        fence: prior.fence,
        commit: "after-edit".into(),
        status: OutcomeStatus::Succeeded,
        outcome: digest('f'),
    };
    assert_eq!(independent.complete(&request).unwrap().completion, request);
    assert!(
        matches!(claimer.claim(&racing.id, &worker, 60_000), Err(Error::PlacementDenied(PlacementDenial::Incompatible(reasons)))
        if reasons == [Ineligible::OutsideAllowList])
    );

    // Edit wins: start from an eligible snapshot. The fixture locks registration
    // so the real editor waits holding the exclusive head lock. Observe the real
    // claim block on the editor, then let it read the newly committed revision.
    let v4 = editor.activate_placement(Some(v3), &good).unwrap();
    let mut hold = locker.transaction().unwrap();
    hold.query_one(
        "SELECT 1 FROM flow_native_v1.worker WHERE incarnation = $1 FOR UPDATE",
        &[&worker],
    )
    .unwrap();
    hold.query_one("SELECT 1 FROM flow_native_v1.invocation WHERE (run, revision, task) = ($1, $2, $3) FOR UPDATE",
        &[&racing.id.run, &racing.id.revision, &racing.id.task]).unwrap();
    let (denied, v5) = thread::scope(|scope| {
        let edit = scope.spawn(|| editor.activate_placement(Some(v4), &narrowed));
        wait_blocked(&mut observer, editor_pid, locker_pid);
        // The reader must not wait for the uncommitted head, registration or
        // invocation row locks. The next snapshot sees the committed edit.
        let prior = explain(&racing.id, &worker);
        assert_eq!(prior.placement_revision, Some(v4));
        assert_eq!(prior.policy, RetainedPlacementStatus::Compatible);
        let claim = scope.spawn(|| claimer.claim(&racing.id, &worker, 60_000));
        wait_blocked(&mut observer, claim_pid, editor_pid);
        hold.commit().unwrap();
        (claim.join().unwrap(), edit.join().unwrap().unwrap())
    });
    let fresh = explain(&racing.id, &worker);
    let denial = PlacementDenial::Incompatible(vec![Ineligible::OutsideAllowList]);
    assert_eq!(fresh.placement_revision, Some(v5));
    assert_eq!(
        fresh.policy,
        RetainedPlacementStatus::Denied(denial.clone())
    );
    assert!(matches!(denied, Err(Error::PlacementDenied(reason)) if reason == denial));
    assert_ready_without_attempt(&mut observer, &racing);
    let restored = editor.activate_placement(Some(v5), &good).unwrap();
    let current = explain(&racing.id, &worker);
    assert_eq!(current.placement_revision, Some(restored));
    let granted = claimer.claim(&racing.id, &worker, 60_000).unwrap().unwrap();
    assert_eq!(explain(&racing.id, &worker), current);
    // Native placement can still republish an existing worker registration.
    assert_eq!(granted.fence.worker_incarnation, worker);
    assert!(
        !observer
            .query_one(
                "SELECT installed_preview FROM flow_native_v1.placement_head WHERE singleton",
                &[],
            )
            .unwrap()
            .get::<_, bool>(0)
    );
    assert_eq!(granted.invocation, racing);
    assert_eq!(granted.fence.epoch, 1);
    assert_eq!(
        recorded_revision(&mut observer, &granted.fence.attempt),
        Some(restored)
    );
    // Fixture-only identity changes, not a restore/admission path.
    observer
        .batch_execute("UPDATE flow_native_v1.deployment SET active = false")
        .unwrap();
    assert!(matches!(
        reader.explain_retained_placement(&racing.id, &worker),
        Err(Error::Rejected(Rejection::Inactive))
    ));
    observer
        .batch_execute(
            "INSERT INTO flow_native_v1.deployment_incarnation (id) VALUES ('two');
             UPDATE flow_native_v1.deployment SET incarnation = 'two', active = true",
        )
        .unwrap();
    let current_reader = PostgresTasks::attach(
        client(url),
        Deployment {
            incarnation: "two".into(),
            ..deployment
        },
    )
    .unwrap();
    assert!(matches!(
        current_reader.explain_retained_placement(&racing.id, &worker),
        Err(Error::Rejected(Rejection::Stale))
    ));
    assert!(matches!(
        reader.explain_retained_placement(&racing.id, &worker),
        Err(Error::Rejected(Rejection::Inactive))
    ));
    observer
        .batch_execute("DELETE FROM flow_native_v1.deployment")
        .unwrap();
    assert!(matches!(
        current_reader.explain_retained_placement(&racing.id, &worker),
        Err(Error::Rejected(Rejection::Inactive))
    ));
}
