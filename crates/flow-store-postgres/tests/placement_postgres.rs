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
use flow_model::result_bundle::{ProposedOutcome, ResultBundle, ReturnValue};
use flow_store::native_task::{
    RetainedPlacementStatus, RuntimeCompatibility, local_preview::output_contract,
};
use flow_store_postgres::{
    Error, ExactPlacedOrdinary, PlacementDenial, PolicySnapshot, PostgresTasks, TaskPlacement,
};
use postgres::{Client, Config, NoTls};

#[cfg(target_os = "linux")]
#[path = "configured_placement/retained_entry.rs"]
mod retained_entry;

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
#[ignore = "requires a fresh disposable PostgreSQL 16+ database"]
fn exact_placed_claims_bind_discovered_runs_before_attempt_creation() {
    let url = std::env::var("RUSTFLOW_TEST_POSTGRES").unwrap();
    let deployment = Deployment {
        namespace: "workspace:r128:edab12984d05476c9a90d0191b04def1".into(),
        incarnation: "one".into(),
    };
    let mut observer = client(&url);
    PostgresTasks::initialize(&mut observer, &deployment).unwrap();
    let mut owner = PostgresTasks::attach(client(&url), deployment.clone()).unwrap();
    let mut worker = PostgresTasks::attach(client(&url), deployment.clone()).unwrap();
    let incarnation = owner.register_worker("loader").unwrap();
    let make_task = |run: &str, definition: char| {
        let mut task = invocation(TASK, 'b');
        task.id.run = run.into();
        task.id.revision = digest(definition);
        task.definition = task.id.revision.clone();
        task.output_contract = output_contract();
        task
    };
    let first = make_task("first-run", 'a');
    let second = make_task("second-run", 'a');
    let unsupported = make_task("unsupported-run", 'd');
    let capability_denied = make_task("restricted-run", 'a');
    let binding = TaskPlacement {
        task: TASK.into(),
        capabilities: labels(["executor:python"]),
    };
    let stronger = TaskPlacement {
        task: TASK.into(),
        capabilities: labels(["executor:python", "restricted-io"]),
    };
    for task in [&first, &second, &unsupported] {
        owner.submit_placed(task, &binding).unwrap();
    }
    owner.submit_placed(&capability_denied, &stronger).unwrap();
    let policy = policy(&incarnation, first.definition.clone());
    let v1 = owner.activate_placement(None, &policy).unwrap();
    let discovered = worker.ready(None, 8).unwrap();
    assert_eq!(
        discovered.ready,
        [
            first.id.clone(),
            capability_denied.id.clone(),
            second.id.clone(),
            unsupported.id.clone(),
        ]
    );

    let original = replacement_state(&mut observer);
    let claim = |worker: &mut PostgresTasks, candidate: &InvocationId, expected| {
        worker.claim_exact_placed_ordinary(candidate, expected, &incarnation, 60_000)
    };
    let first_route = || ExactPlacedOrdinary {
        deployment: &deployment,
        invocation: &first,
        predecessors: &[],
        placement: &binding,
        policy_revision: v1,
    };
    let wrong_inputs = Invocation {
        inputs: digest('e'),
        ..first.clone()
    };
    let crossed_deployment = Deployment {
        incarnation: "stale".into(),
        ..deployment.clone()
    };
    let wrong_predecessors = ["missing-parent".to_owned()];
    assert!(
        claim(&mut worker, &discovered.ready[2], first_route())
            .unwrap()
            .is_none()
    );
    for expected in [
        ExactPlacedOrdinary {
            deployment: &crossed_deployment,
            ..first_route()
        },
        ExactPlacedOrdinary {
            invocation: &wrong_inputs,
            ..first_route()
        },
        ExactPlacedOrdinary {
            predecessors: &wrong_predecessors,
            ..first_route()
        },
        ExactPlacedOrdinary {
            placement: &stronger,
            ..first_route()
        },
    ] {
        assert!(
            claim(&mut worker, &discovered.ready[0], expected)
                .unwrap()
                .is_none()
        );
    }
    assert!(matches!(
        claim(
            &mut worker,
            &discovered.ready[3],
            ExactPlacedOrdinary { invocation: &unsupported, ..first_route() },
        ),
        Err(Error::PlacementDenied(PlacementDenial::Incompatible(reasons)))
            if reasons == [Ineligible::UnsupportedRevision]
    ));
    assert!(matches!(
        claim(
            &mut worker,
            &discovered.ready[1],
            ExactPlacedOrdinary {
                invocation: &capability_denied,
                placement: &stronger,
                ..first_route()
            },
        ),
        Err(Error::PlacementDenied(PlacementDenial::Incompatible(reasons)))
            if reasons == [Ineligible::MissingCapability("restricted-io".into())]
    ));
    assert_eq!(replacement_state(&mut observer), original);

    // Even the same worker and unchanged eligibility cannot use a selection
    // checked under the old head.
    let v2 = owner.activate_placement(Some(v1), &policy).unwrap();
    let replaced = replacement_state(&mut observer);
    assert!(
        claim(&mut worker, &discovered.ready[0], first_route())
            .unwrap()
            .is_none()
    );
    assert_eq!(replacement_state(&mut observer), replaced);

    for (candidate, invocation, value) in [
        (&discovered.ready[0], &first, ReturnValue::Bool(false)),
        (&discovered.ready[2], &second, ReturnValue::Integer(42)),
    ] {
        let expected = ExactPlacedOrdinary {
            invocation,
            policy_revision: v2,
            ..first_route()
        };
        let admission = claim(&mut worker, candidate, expected).unwrap().unwrap();
        assert_eq!(&admission.invocation, invocation);
        assert_eq!(&admission.fence.invocation, candidate);
        assert_eq!(admission.fence.epoch, 1);
        assert_eq!(admission.fence.deployment, deployment);
        assert_eq!(admission.fence.worker_incarnation, incarnation);
        assert_eq!(
            recorded_revision(&mut observer, &admission.fence.attempt),
            Some(v2)
        );
        let bundle = ResultBundle::new(
            &deployment.namespace,
            ProposedOutcome::Succeeded {
                returned: Some(value),
                outputs: vec![],
                checks: vec![],
            },
        )
        .unwrap();
        let completion = Completion {
            commit: format!("commit-{}", candidate.run),
            fence: admission.fence,
            status: OutcomeStatus::Succeeded,
            outcome: bundle.outcome_digest(),
        };
        let receipt = worker.complete_bundle(&completion, &bundle).unwrap();
        assert_eq!(receipt.completion, completion);
        assert_eq!(owner.lookup(&completion.commit).unwrap(), Some(receipt));
        assert_eq!(
            owner.lookup_bundle(&completion.commit).unwrap(),
            Some(bundle)
        );
    }
    assert_ready_without_attempt(&mut observer, &unsupported);
    assert_ready_without_attempt(&mut observer, &capability_denied);
}

// Compare retained values, not just row counts: a rejected operation must not
// advance an epoch, change a lease, move the head, or rewrite a receipt in place.
fn replacement_state(observer: &mut Client) -> String {
    observer
        .query_one(
            "SELECT jsonb_build_array(
                (SELECT jsonb_agg(w ORDER BY incarnation) FROM flow_native_v1.worker w),
                (SELECT to_jsonb(h) FROM flow_native_v1.placement_head h WHERE singleton),
                (SELECT jsonb_agg(p ORDER BY revision) FROM flow_native_v1.placement_policy p),
                (SELECT jsonb_agg(i ORDER BY run, revision, task) FROM flow_native_v1.invocation i),
                (SELECT jsonb_agg(a ORDER BY id) FROM flow_native_v1.attempt a),
                (SELECT jsonb_agg(r ORDER BY commit_id) FROM flow_native_v1.acceptance r)
            )::text",
            &[],
        )
        .unwrap()
        .get(0)
}

#[test]
#[ignore = "requires a fresh disposable PostgreSQL 16+ database"]
fn same_slot_replacement_preserves_exact_native_authority() {
    let url = &std::env::var("RUSTFLOW_TEST_POSTGRES_WORKER_REPLACEMENT")
        .expect("fresh disposable fixture config");
    let deployment = Deployment {
        namespace: "placement-replacement".into(),
        incarnation: "one".into(),
    };
    let mut observer = client(url);
    PostgresTasks::initialize(&mut observer, &deployment).unwrap();
    let attach = |conn| PostgresTasks::attach(conn, deployment.clone()).unwrap();
    let mut controller_conn = client(url);
    let controller_pid = pid(&mut controller_conn);
    let mut controller = attach(controller_conn);
    let mut original = attach(client(url));
    let mut replacement = attach(client(url));
    let old = original.register_worker("loader").unwrap();
    let new = replacement.register_worker("loader").unwrap();
    assert_ne!(old, new);
    let accepted = invocation("accepted", 'b');
    let admitted = invocation("admitted", 'd');
    let queued = invocation("queued", 'e');
    let binding = TaskPlacement {
        task: TASK.into(),
        capabilities: labels(["executor:python"]),
    };
    for task in [&accepted, &admitted, &queued] {
        controller.submit_placed(task, &binding).unwrap();
    }
    let mut incumbent = policy(&old, queued.definition.clone());
    incumbent.group_routes[0].1.slots = Some(labels(["loader"]));
    let v1 = controller.activate_placement(None, &incumbent).unwrap();
    let mut duplicate = incumbent.clone();
    duplicate
        .workers
        .insert(new.clone(), incumbent.workers[&old].clone());
    let before = replacement_state(&mut observer);
    assert!(matches!(
        controller.activate_placement(Some(v1), &duplicate),
        Err(Error::Rejected(Rejection::Invalid))
    ));
    assert!(matches!(
        replacement.claim(&queued.id, &new, 60_000),
        Err(Error::PlacementDenied(PlacementDenial::WorkerNotAccepted))
    ));
    assert_eq!(replacement_state(&mut observer), before);

    let result = |fence, commit: &str| Completion {
        fence,
        commit: commit.into(),
        status: OutcomeStatus::Succeeded,
        outcome: digest('f'),
    };
    let first = original.claim(&accepted.id, &old, 60_000).unwrap().unwrap();
    let accepted_request = result(first.fence, "accepted-before-replacement");
    let accepted_receipt = original.complete(&accepted_request).unwrap();
    let live = original.claim(&admitted.id, &old, 60_000).unwrap().unwrap();
    assert_eq!(
        recorded_revision(&mut observer, &live.fence.attempt),
        Some(v1)
    );
    drop(original);

    // Reconnect with the exact retained registration, not a slot lookup or
    // another register call. The new registration alone has no prior authority.
    let mut resumed_conn = client(url);
    let resumed_pid = pid(&mut resumed_conn);
    let mut resumed = attach(resumed_conn);
    let prior = resumed
        .explain_retained_placement(&queued.id, &old)
        .unwrap()
        .unwrap();
    assert_eq!(prior.worker_incarnation, old);
    assert_eq!(prior.worker_slot, "loader");
    assert_eq!(prior.placement_revision, Some(v1));
    assert_eq!(prior.policy, RetainedPlacementStatus::Compatible);
    assert_eq!(
        resumed.complete(&accepted_request).unwrap(),
        accepted_receipt
    );

    // The editor holds the exclusive head lock while waiting for the new
    // registration. The old session's claim must observe the winning edit.
    let mut locker = client(url);
    let locker_pid = pid(&mut locker);
    let mut hold = locker.transaction().unwrap();
    hold.query_one(
        "SELECT 1 FROM flow_native_v1.worker WHERE incarnation = $1 FOR UPDATE",
        &[&new],
    )
    .unwrap();
    let mut next = incumbent.clone();
    next.workers = BTreeMap::from([(new.clone(), incumbent.workers[&old].clone())]);
    let (v2, denied) = thread::scope(|scope| {
        let edit = scope.spawn(|| controller.activate_placement(Some(v1), &next));
        wait_blocked(&mut observer, controller_pid, locker_pid);
        let claim = scope.spawn(|| resumed.claim(&queued.id, &old, 60_000));
        wait_blocked(&mut observer, resumed_pid, controller_pid);
        hold.commit().unwrap();
        (edit.join().unwrap().unwrap(), claim.join().unwrap())
    });
    assert_eq!(v2, v1 + 1);
    assert!(matches!(
        denied,
        Err(Error::PlacementDenied(PlacementDenial::WorkerNotAccepted))
    ));
    assert_ready_without_attempt(&mut observer, &queued);
    for (worker, expected) in [
        (
            &old,
            RetainedPlacementStatus::Denied(PlacementDenial::WorkerNotAccepted),
        ),
        (&new, RetainedPlacementStatus::Compatible),
    ] {
        let report = resumed
            .explain_retained_placement(&queued.id, worker)
            .unwrap()
            .unwrap();
        assert_eq!(report.invocation, queued.id);
        assert_eq!(report.definition, queued.definition);
        assert_eq!(report.worker_slot, "loader");
        assert_eq!(&report.worker_incarnation, worker);
        assert_eq!(report.placement_revision, Some(v2));
        assert_eq!(report.policy, expected);
    }

    let current = replacement
        .claim(&queued.id, &new, 60_000)
        .unwrap()
        .unwrap();
    assert_eq!(current.invocation, queued);
    assert_eq!(current.fence.worker_incarnation, new);
    assert_eq!(current.fence.epoch, 1);
    assert_eq!(
        recorded_revision(&mut observer, &current.fence.attempt),
        Some(v2)
    );

    let before = replacement_state(&mut observer);
    assert!(matches!(
        controller.activate_placement(Some(v1), &incumbent),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    let mut substituted = accepted_request.clone();
    substituted.fence.worker_incarnation.clone_from(&new);
    assert!(matches!(
        replacement.complete(&substituted),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    let mut wrong_fence = live.fence.clone();
    wrong_fence.worker_incarnation.clone_from(&new);
    assert!(matches!(
        replacement.renew(&wrong_fence, 60_000),
        Err(Error::Rejected(Rejection::Stale))
    ));
    assert!(matches!(
        replacement.complete(&result(wrong_fence, "not-the-old-attempt")),
        Err(Error::Rejected(Rejection::Stale))
    ));
    assert_eq!(
        resumed.complete(&accepted_request).unwrap(),
        accepted_receipt
    );
    assert_eq!(replacement_state(&mut observer), before);

    resumed.renew(&live.fence, 60_000).unwrap();
    let live_request = result(live.fence, "finished-under-old-fence");
    assert_eq!(
        resumed.complete(&live_request).unwrap().completion,
        live_request
    );
    let current_request = result(current.fence, "finished-under-new-fence");
    let current_receipt = replacement.complete(&current_request).unwrap();
    drop(replacement);
    let mut reopened = attach(client(url));
    assert_eq!(
        reopened.lookup(&accepted_request.commit).unwrap(),
        Some(accepted_receipt)
    );
    assert_eq!(
        reopened.lookup(&current_request.commit).unwrap(),
        Some(current_receipt.clone())
    );
    assert_eq!(
        reopened.complete(&current_request).unwrap(),
        current_receipt
    );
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
