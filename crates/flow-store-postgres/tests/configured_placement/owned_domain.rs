use super::*;
use flow_core::worker_policy::{GroupScope, GroupSelector, TaskGroup, TaskSelection};
use flow_store_postgres::{
    ActiveTasks, DomainGrant, DomainSpec,
    owned_control::{Acceptance, Control},
};
use std::{path::Path, time::Instant};

#[test]
#[ignore = "probe for the installed owned-domain fixture, after staging the inactive copy"]
fn inactive_owned_copy_refuses_original_worker() {
    use flow_model::native_task::Fence;

    let source = std::env::var("RUSTFLOW_TEST_P21_SOURCE").unwrap();
    let target = std::env::var("RUSTFLOW_TEST_P21_TARGET").unwrap();
    let socket = std::env::var("RUSTFLOW_TEST_POSTGRES_SOCKET").unwrap();
    let socket = Path::new(&socket);
    let config = |dsn: &str| {
        let mut config: tokio_postgres::Config = dsn.parse().unwrap();
        config.ssl_mode(tokio_postgres::config::SslMode::Disable);
        config
    };
    let until = || Instant::now() + Duration::from_secs(5);
    let mut source_read = connect(&source);
    let old = source_read.query_one(
        "SELECT json_build_object(
             'deployment', json_build_object('namespace', d.namespace, 'incarnation', d.incarnation),
             'invocation', json_build_object('run', a.run, 'revision', a.revision, 'task', a.task),
             'worker_incarnation', a.worker, 'attempt', a.id, 'epoch', a.epoch)::text,
             s.domain, s.generation, a.placement_revision
         FROM flow_native_v1.attempt a
         JOIN flow_native_v1.scheduling_domain_admission s ON s.attempt = a.id
         JOIN flow_native_v1.worker w ON w.incarnation = a.worker
         JOIN flow_native_v1.deployment d ON d.incarnation = w.deployment
         WHERE a.task = 'a_hold' AND a.state = 'held' AND NOT d.active",
        &[],
    ).unwrap();
    let old_fence: Fence = serde_json::from_str(old.get(0)).unwrap();
    let old_grant = DomainGrant {
        domain: old.get(1),
        generation: old.get(2),
        placement_revision: old.get(3),
    };

    let prepared: serde_json::Value = serde_json::from_str(
        source_read
            .query_one(
                "SELECT convert_from(preview_completion, 'UTF8')
             FROM flow_native_v1.attempt WHERE task = 'b_producer' AND state = 'complete'",
                &[],
            )
            .unwrap()
            .get(0),
    )
    .unwrap();
    let accepted: Completion = serde_json::from_value(prepared["completion"].clone()).unwrap();
    let accepted_bundle =
        ResultBundle::parse(prepared["canonical_bundle"].as_str().unwrap().as_bytes()).unwrap();
    assert_eq!(accepted.fence.deployment, old_fence.deployment);

    let (fresh, active) = call(PostgresTasks::local_preview_recovery_status(&mut connect(
        &target,
    )));
    assert_eq!(fresh.namespace, old_fence.deployment.namespace);
    assert_ne!(fresh.incarnation, old_fence.deployment.incarnation);
    assert!(!active);
    let target_config = config(&target);
    assert!(matches!(
        Control::attach(
            socket,
            &target_config,
            old_fence.deployment.clone(),
            until()
        ),
        Err(Error::Rejected(Rejection::Inactive))
    ));
    let mut control = call(Control::attach(
        socket,
        &target_config,
        fresh.clone(),
        until(),
    ));
    assert!(matches!(
        control.claim_owned_ordinary(
            &old_fence.invocation,
            &old_fence.worker_incarnation,
            1_000,
            old_grant,
            until(),
        ),
        Err(Error::Rejected(Rejection::Inactive))
    ));

    let reader = call(PostgresTasks::attach(connect(&target), fresh.clone()));
    assert_eq!(
        call(reader.lookup(&accepted.commit)).unwrap().completion,
        accepted
    );
    assert_eq!(
        call(reader.lookup_bundle(&accepted.commit)),
        Some(accepted_bundle)
    );
    let bundle = ResultBundle::new(
        &fresh.namespace,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Null),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap();
    let late = Completion {
        commit: format!("local:{}", old_fence.attempt),
        fence: old_fence,
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    };
    assert_eq!(call(reader.lookup(&late.commit)), None);
    let mut writer = call(Acceptance::attach(socket, &target_config, fresh, until()));
    assert!(matches!(
        writer.complete_installed_inline(&late, Some(&bundle), until),
        Err(Error::Rejected(Rejection::Inactive))
    ));
    assert_eq!(call(reader.lookup(&late.commit)), None);
    println!(
        "Original owned admission and late publication refused as Inactive; exact accepted receipt readable"
    );
}

fn group(name: &str) -> TaskSelection {
    TaskSelection {
        groups: [GroupSelector {
            name: name.into(),
            scope: GroupScope::Recursive,
        }]
        .into(),
        ..TaskSelection::default()
    }
}

fn spec(name: &str, owner: &str) -> DomainSpec {
    DomainSpec {
        members: group(name),
        owner_slot: owner.into(),
    }
}

#[test]
#[ignore = "requires a dedicated fresh disposable PostgreSQL 16+ database and Unix socket"]
fn owned_scalar_domains_arbitrate_drain_and_preserve_attempt_fences() {
    let url = std::env::var("RUSTFLOW_TEST_POSTGRES_OWNED_DOMAIN").unwrap();
    let socket = std::env::var("RUSTFLOW_TEST_POSTGRES_SOCKET").unwrap();
    let mut config: tokio_postgres::Config = url.parse().unwrap();
    config.ssl_mode(tokio_postgres::config::SslMode::Disable);
    let deadline = || Instant::now() + Duration::from_secs(5);

    let mut admin = connect(&url);
    let mut store = call(PostgresTasks::initialize_local_preview(connect(&url)));
    let deployment = store.deployment().clone();
    let first = task("first");
    let lost = task("lost");
    let queued = task("queued");
    let successor = task("successor");
    let archive = task("archive");
    let predecessors = [first.id.task.clone()];
    let plan = [&first, &lost, &queued, &successor, &archive].map(|invocation| PreviewSubmission {
        invocation,
        predecessors: if invocation.id == successor.id {
            &predecessors
        } else {
            &[]
        },
        retry: None,
    });
    let bindings: BTreeMap<_, _> = plan
        .iter()
        .zip(["read", "read", "read", "write", "archive"])
        .map(|(task, capability)| {
            let task = &task.invocation.id.task;
            (
                task.clone(),
                TaskPlacement {
                    runtime: None,
                    task: task.clone(),
                    capabilities: [capability.into()].into(),
                },
            )
        })
        .collect();
    let facts = |slot: &str, capabilities: &[&str]| WorkerFacts {
        slot: slot.into(),
        capabilities: capabilities
            .iter()
            .map(|capability| (*capability).into())
            .collect(),
        supported: plan
            .iter()
            .map(|task| DefinitionRevision {
                task: task.invocation.id.task.clone(),
                revision: task.invocation.definition.clone(),
            })
            .collect(),
        ..WorkerFacts::default()
    };
    let policy = PolicySnapshot {
        tasks: bindings.keys().cloned().collect(),
        groups: BTreeMap::from([
            (
                "pipeline".into(),
                TaskGroup {
                    tasks: ["first".into(), "lost".into()].into(),
                    children: ["downstream".into()].into(),
                },
            ),
            (
                "downstream".into(),
                TaskGroup {
                    tasks: ["queued".into(), "successor".into()].into(),
                    ..TaskGroup::default()
                },
            ),
            (
                "archive".into(),
                TaskGroup {
                    tasks: ["archive".into()].into(),
                    ..TaskGroup::default()
                },
            ),
        ]),
        workers: BTreeMap::from([
            ("old".into(), facts("old", &["read", "write"])),
            (
                "replacement".into(),
                facts("replacement", &["read", "write"]),
            ),
            ("restricted".into(), facts("restricted", &["read"])),
        ]),
        offline_profiles: BTreeMap::from([("offline".into(), facts("offline", &["archive"]))]),
        ..PolicySnapshot::default()
    };
    let domains = || {
        BTreeMap::from([
            ("pipeline".into(), spec("pipeline", "old")),
            ("archive".into(), spec("archive", "offline")),
        ])
    };
    let mut disjoint = policy.clone();
    disjoint
        .workers
        .get_mut("old")
        .unwrap()
        .capabilities
        .remove("write");
    disjoint
        .workers
        .get_mut("replacement")
        .unwrap()
        .capabilities
        .remove("read");
    let mut overlap = domains();
    overlap.insert("duplicate".into(), spec("downstream", "old"));
    let incomplete = BTreeMap::from([("pipeline".into(), spec("pipeline", "old"))]);
    let mut hard_pin = domains();
    hard_pin.insert("pipeline".into(), spec("pipeline", "restricted"));
    for (policy, domains) in [
        (&disjoint, &domains()),
        (&policy, &overlap),
        (&policy, &incomplete),
        (&policy, &hard_pin),
    ] {
        assert!(matches!(
            store.configure_owned_local_preview(&plan, &bindings, policy, domains),
            Err(Error::Rejected(Rejection::Invalid)),
        ));
        assert_eq!(counts(&mut admin), (0, 0, 0, 0));
    }

    let (revision, workers) =
        call(store.configure_owned_local_preview(&plan, &bindings, &policy, &domains()));
    let old = workers["old"].as_str();
    let replacement = workers["replacement"].as_str();
    let restricted = workers["restricted"].as_str();
    assert!(!workers.contains_key("offline"));
    let grant = |domain, generation| DomainGrant {
        domain,
        placement_revision: revision,
        generation,
    };
    let initial = grant("pipeline", 1);
    let offline = call(store.owned_domain("archive")).unwrap();
    assert!(offline.draining && offline.owner.is_none() && offline.eligible_slots == ["offline"]);
    assert!(
        call(store.claim_owned_ordinary(&archive.id, old, 60_000, grant("archive", 1))).is_none()
    );
    assert!(call(store.claim(&queued.id, old, 60_000)).is_none());
    assert!(call(store.claim_owned_ordinary(&successor.id, old, 60_000, initial)).is_none());
    assert!(
        call(store.claim_owned_ordinary(&queued.id, old, 60_000, grant("archive", 1))).is_none()
    );
    assert!(call(store.claim_owned_ordinary(&queued.id, replacement, 60_000, initial)).is_none());
    assert!(
        call(store.claim_owned_ordinary(
            &queued.id,
            old,
            60_000,
            DomainGrant {
                placement_revision: revision + 1,
                ..initial
            }
        ))
        .is_none()
    );
    assert_eq!(counts(&mut admin).3, 0);
    assert!(matches!(
        store.handoff_owned_domain(initial, replacement, ActiveTasks::Settle),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        store.handoff_owned_domain_fresh(initial, "old", ActiveTasks::Settle),
        Err(Error::Rejected(Rejection::Conflict))
    ));

    let lost_claim = call(store.claim_owned_ordinary(&lost.id, old, 20, initial)).unwrap();
    // Make a real claim wait at an invocation row it cannot yet change. Its
    // domain share lock must prevent drain from racing ahead of the COMMIT.
    let mut locker = connect(&url);
    let locker_pid = pid(&mut locker);
    let mut claim_client = connect(&url);
    let claim_pid = pid(&mut claim_client);
    let mut drain_client = connect(&url);
    let drain_pid = pid(&mut drain_client);
    let mut claimer = call(PostgresTasks::attach(claim_client, deployment.clone()));
    let mut drainer = call(PostgresTasks::attach(drain_client, deployment.clone()));
    let mut lock = locker.transaction().unwrap();
    lock.query_one(
        "SELECT 1 FROM flow_native_v1.invocation WHERE task='first' FOR UPDATE",
        &[],
    )
    .unwrap();
    let (admitted, drained) = thread::scope(|scope| {
        let claim =
            scope.spawn(|| call(claimer.claim_owned_ordinary(&first.id, old, 60_000, initial)));
        wait_blocked(&mut admin, claim_pid, locker_pid);
        let drain = scope.spawn(|| call(drainer.drain_owned_domain(initial)));
        wait_blocked(&mut admin, drain_pid, claim_pid);
        lock.commit().unwrap();
        (claim.join().unwrap().unwrap(), drain.join().unwrap())
    });
    assert!(drained.draining && drained.generation == 1 && drained.owner.as_deref() == Some(old));
    assert_eq!(call(store.drain_owned_domain(initial)), drained);
    assert!(call(store.claim_owned_ordinary(&queued.id, old, 60_000, initial)).is_none());
    assert!(matches!(
        store.handoff_owned_domain(initial, replacement, ActiveTasks::Settle),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert_eq!(call(store.recover_expired(&lost.id)), Recovery::Held);

    let socket = Path::new(&socket);
    let mut control = call(Control::attach(
        socket,
        &config,
        deployment.clone(),
        deadline(),
    ));
    assert!(call(control.renew(&admitted.fence, 60_000, deadline())) >= admitted.lease_until_ms);
    let mut accept = call(Acceptance::attach(
        socket,
        &config,
        deployment.clone(),
        deadline(),
    ));
    let mut readback = call(Acceptance::attach(
        socket,
        &config,
        deployment.clone(),
        deadline(),
    ));
    let bundle = ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Bool(false)),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap();
    let completion = Completion {
        commit: format!("local:{}", admitted.fence.attempt),
        fence: admitted.fence,
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    };
    let receipt = call(accept.complete_installed_inline(&completion, Some(&bundle), deadline));
    assert_eq!(receipt.completion, completion);
    assert_eq!(
        call(readback.lookup_preview_inline(&completion, Some(&bundle), deadline())),
        Some(receipt.clone())
    );
    let unaccepted = call(store.register_worker("replacement"));
    for worker in [restricted, unaccepted.as_str()] {
        assert!(matches!(
            store.handoff_owned_domain(initial, worker, ActiveTasks::Settle),
            Err(Error::Rejected(Rejection::Conflict))
        ));
    }
    assert!(matches!(
        store.configure_local_preview(&plan, &bindings, Some(revision), &policy),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    let start = Barrier::new(2);
    let handoff = |store: &mut PostgresTasks| {
        start.wait();
        store.handoff_owned_domain(initial, replacement, ActiveTasks::Settle)
    };
    let moved = thread::scope(|scope| {
        let other = scope.spawn(|| handoff(&mut drainer));
        match (handoff(&mut store), other.join().unwrap()) {
            (Ok(state), Err(Error::Rejected(Rejection::Stale)))
            | (Err(Error::Rejected(Rejection::Stale)), Ok(state)) => state,
            result => panic!("competing handoffs did not elect one generation: {result:?}"),
        }
    });
    assert_eq!(moved.generation, 2);
    assert_eq!(moved.owner.as_deref(), Some(replacement));
    assert!(!moved.draining);
    assert_eq!(
        call(readback.lookup_preview_inline(&completion, Some(&bundle), deadline())),
        Some(receipt.clone())
    );
    assert!(matches!(
        store.drain_owned_domain(initial),
        Err(Error::Rejected(Rejection::Stale))
    ));

    let mut worker = call(Control::attach(
        socket,
        &config,
        deployment.clone(),
        deadline(),
    ));
    let next = grant("pipeline", 2);
    for (id, who, grant) in [
        (&queued.id, old, initial),
        (&queued.id, old, next),
        (&queued.id, replacement, initial),
        (&lost.id, replacement, next),
        (&first.id, replacement, next),
    ] {
        assert!(call(worker.claim_owned_ordinary(id, who, 60_000, grant, deadline())).is_none());
    }
    let dependent =
        call(worker.claim_owned_ordinary(&successor.id, replacement, 60_000, next, deadline()))
            .unwrap();
    assert_eq!(dependent.fence.epoch, 1);
    assert_eq!(dependent.predecessors.len(), 1);
    assert_eq!(dependent.predecessors[0].commit, completion.commit);
    assert_eq!(dependent.predecessors[0].outcome, completion.outcome);
    assert_eq!(
        admin
            .query_one(
                "SELECT id, state FROM flow_native_v1.attempt WHERE task='lost'",
                &[]
            )
            .map(|row| (row.get::<_, String>(0), row.get::<_, String>(1)))
            .unwrap(),
        (lost_claim.fence.attempt, "held".into()),
    );
    let before_enrollment = counts(&mut admin);
    assert_eq!(before_enrollment.3, 3);
    assert!(matches!(
        PostgresTasks::stage_restore(&mut admin, &deployment),
        Err(Error::UnsupportedFormat)
    ));

    let start = Barrier::new(2);
    let enroll = |store: &mut PostgresTasks| {
        start.wait();
        store.handoff_owned_domain_fresh(grant("archive", 1), "offline", ActiveTasks::Settle)
    };
    let (enrolled_revision, enrolled) = thread::scope(|scope| {
        let other = scope.spawn(|| enroll(&mut drainer));
        match (enroll(&mut store), other.join().unwrap()) {
            (Ok(result), Err(Error::Rejected(Rejection::Stale)))
            | (Err(Error::Rejected(Rejection::Stale)), Ok(result)) => result,
            result => panic!("competing enrollment did not elect one incarnation: {result:?}"),
        }
    });
    assert_eq!((enrolled_revision, enrolled.generation), (revision + 1, 2));
    assert_eq!(
        counts(&mut admin),
        (
            before_enrollment.0,
            before_enrollment.1 + 1,
            before_enrollment.2 + 1,
            before_enrollment.3,
        ),
        "competing enrollment must publish one worker and one policy without changing work"
    );
    assert_eq!(enrolled.eligible_slots, offline.eligible_slots);
    let enrolled_worker = enrolled.owner.as_deref().unwrap();
    let applied = call(store.reopen_owned_local_preview(
        &plan,
        &bindings,
        &policy,
        &domains(),
        enrolled_revision,
    ));
    assert_eq!(applied.workers["offline"], enrolled_worker);
    let enrolled_grant = DomainGrant {
        placement_revision: enrolled_revision,
        ..grant("archive", 2)
    };
    assert!(
        call(worker.claim_owned_ordinary(
            &archive.id,
            enrolled_worker,
            60_000,
            enrolled_grant,
            deadline()
        ))
        .is_some()
    );
    let refreshed = DomainGrant {
        placement_revision: enrolled_revision,
        ..next
    };
    assert!(call(store.claim_owned_ordinary(&queued.id, replacement, 60_000, next)).is_none());
    call(store.drain_owned_domain(refreshed));
    assert!(matches!(
        store.handoff_owned_domain_fresh(refreshed, "replacement", ActiveTasks::Settle),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    let dependent_completion = Completion {
        commit: format!("local:{}", dependent.fence.attempt),
        fence: dependent.fence,
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    };
    call(accept.complete_installed_inline(&dependent_completion, Some(&bundle), deadline));
    let (fresh_revision, fresh) =
        call(store.handoff_owned_domain_fresh(refreshed, "replacement", ActiveTasks::Settle));
    let fresh_worker = fresh.owner.as_deref().unwrap();
    assert_eq!((fresh_revision, fresh.generation), (revision + 2, 3));
    assert_ne!(fresh_worker, replacement);
    let fresh_grant = DomainGrant {
        placement_revision: fresh_revision,
        generation: fresh.generation,
        ..next
    };
    assert!(
        call(store.claim_owned_ordinary(&queued.id, replacement, 60_000, fresh_grant)).is_none()
    );
    assert!(
        call(store.claim_owned_ordinary(&lost.id, fresh_worker, 60_000, fresh_grant)).is_none()
    );
    assert!(
        call(store.claim_owned_ordinary(&queued.id, fresh_worker, 60_000, fresh_grant)).is_some()
    );
    assert_eq!(
        call(readback.lookup_preview_inline(&completion, Some(&bundle), deadline())),
        Some(receipt)
    );

    assert!(PostgresTasks::deactivate_local_preview(&mut admin, &deployment.incarnation).is_err());
    for invocation in [&archive, &queued] {
        assert_eq!(
            call(store.cancel(&invocation.id)),
            Cancellation::HeldForRecovery
        );
    }
    assert_eq!(
        call(PostgresTasks::deactivate_local_preview(
            &mut admin,
            &deployment.incarnation
        )),
        deployment
    );
    admin
        .execute(
            "UPDATE flow_native_v1.acceptance SET outcome = 'sha256:' || repeat('0', 64)
         WHERE commit_id = $1",
            &[&completion.commit],
        )
        .unwrap();
    assert!(PostgresTasks::inspect_local_preview_owned(&mut admin).is_err());
    assert!(
        PostgresTasks::validate_local_preview_restore(&mut admin, &deployment.incarnation, None)
            .is_err()
    );
    admin
        .execute(
            "UPDATE flow_native_v1.acceptance SET outcome = $2 WHERE commit_id = $1",
            &[&completion.commit, &completion.outcome],
        )
        .unwrap();
    admin
        .execute(
            "UPDATE flow_native_v1.scheduling_domain_admission SET generation = 2
         WHERE attempt = (SELECT id FROM flow_native_v1.attempt WHERE task = 'queued')",
            &[],
        )
        .unwrap();
    assert!(
        PostgresTasks::stage_local_preview_copy(&mut admin, &deployment.incarnation, None).is_err()
    );
    admin
        .execute(
            "UPDATE flow_native_v1.scheduling_domain_admission SET generation = 3
         WHERE attempt = (SELECT id FROM flow_native_v1.attempt WHERE task = 'queued')",
            &[],
        )
        .unwrap();
    let fresh = call(PostgresTasks::stage_local_preview_copy(
        &mut admin,
        &deployment.incarnation,
        None,
    ));
    assert_ne!(fresh, deployment);
    assert_eq!(
        call(PostgresTasks::validate_local_preview_restore(
            &mut admin,
            &fresh.incarnation,
            None
        )),
        fresh
    );
    let (identity, active, copied) = call(PostgresTasks::inspect_local_preview_owned(&mut admin));
    assert_eq!(identity, fresh);
    assert!(!active);
    assert_eq!(copied.revision, fresh_revision);
    assert_eq!(
        copied.domains["pipeline"].state.owner.as_deref(),
        Some(fresh_worker)
    );
    assert_eq!(copied.domains["pipeline"].state.generation, 3);
    assert_eq!(
        call(PostgresTasks::inspect_local_preview(&mut admin))
            .tasks
            .len(),
        plan.len()
    );
    assert!(matches!(
        PostgresTasks::activate_local_preview_restore(&mut admin, &fresh.incarnation, None),
        Err(Error::UnsupportedFormat)
    ));
}

fn wait_any_blocked(admin: &mut Client, blocker: i32) {
    let until = Instant::now() + Duration::from_secs(2);
    while !admin
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM pg_stat_activity
                            WHERE $1 = ANY(pg_blocking_pids(pid)))",
            &[&blocker],
        )
        .unwrap()
        .get::<_, bool>(0)
    {
        assert!(
            Instant::now() < until,
            "expected a backend blocked on {blocker}"
        );
        thread::sleep(Duration::from_millis(5));
    }
}

fn admissions(admin: &mut Client) -> Vec<(String, String, String, i64)> {
    admin
        .query(
            "SELECT a.task, a.worker, a.state, s.generation
             FROM flow_native_v1.attempt a
             JOIN flow_native_v1.scheduling_domain_admission s ON s.attempt = a.id
             ORDER BY a.task, a.epoch",
            &[],
        )
        .unwrap()
        .into_iter()
        .map(|row| (row.get(0), row.get(1), row.get(2), row.get(3)))
        .collect()
}

/// R32-P37/WP09 and R32-P38: an explicitly allowed handoff of a drained
/// domain with active members. Each admitted task keeps its own fence; the old
/// generation can never admit again; the replacement cannot duplicate an
/// active or held task; expiry still uses ordinary recovery.
#[test]
#[ignore = "requires a dedicated fresh disposable PostgreSQL 16+ database and Unix socket"]
fn retained_active_handoff_keeps_claims_and_fences_the_stale_owner() {
    use flow_store_postgres::ActiveTasks::{Retain, Settle};

    let url = std::env::var("RUSTFLOW_TEST_POSTGRES_OWNED_RETAIN").unwrap();
    let socket = std::env::var("RUSTFLOW_TEST_POSTGRES_SOCKET").unwrap();
    let socket = Path::new(&socket);
    let mut config: tokio_postgres::Config = url.parse().unwrap();
    config.ssl_mode(tokio_postgres::config::SslMode::Disable);
    let deadline = || Instant::now() + Duration::from_secs(5);

    let mut admin = connect(&url);
    let mut store = call(PostgresTasks::initialize_local_preview(connect(&url)));
    let deployment = store.deployment().clone();
    let first = task("first");
    let lost = task("lost");
    let queued = task("queued");
    let successor = task("successor");
    let predecessors = [first.id.task.clone()];
    let plan = [&first, &lost, &queued, &successor].map(|invocation| PreviewSubmission {
        invocation,
        predecessors: if invocation.id == successor.id {
            &predecessors
        } else {
            &[]
        },
        retry: None,
    });
    let bindings: BTreeMap<_, _> = plan
        .iter()
        .map(|task| {
            let task = &task.invocation.id.task;
            (
                task.clone(),
                TaskPlacement {
                    runtime: None,
                    task: task.clone(),
                    capabilities: ["main".into()].into(),
                },
            )
        })
        .collect();
    let facts = |slot: &str| WorkerFacts {
        slot: slot.into(),
        capabilities: ["main".into()].into(),
        supported: plan
            .iter()
            .map(|task| DefinitionRevision {
                task: task.invocation.id.task.clone(),
                revision: task.invocation.definition.clone(),
            })
            .collect(),
        ..WorkerFacts::default()
    };
    let policy = PolicySnapshot {
        tasks: bindings.keys().cloned().collect(),
        groups: BTreeMap::from([(
            "pipeline".into(),
            TaskGroup {
                tasks: bindings.keys().cloned().collect(),
                ..TaskGroup::default()
            },
        )]),
        workers: BTreeMap::from([
            ("old".into(), facts("old")),
            ("replacement".into(), facts("replacement")),
        ]),
        ..PolicySnapshot::default()
    };
    let domains = BTreeMap::from([("pipeline".into(), spec("pipeline", "old"))]);
    let (revision, workers) =
        call(store.configure_owned_local_preview(&plan, &bindings, &policy, &domains));
    let old = workers["old"].as_str();
    let replacement = workers["replacement"].as_str();
    let g1 = DomainGrant {
        domain: "pipeline",
        placement_revision: revision,
        generation: 1,
    };
    let g2 = DomainGrant {
        generation: 2,
        ..g1
    };

    let mut control = call(Control::attach(
        socket,
        &config,
        deployment.clone(),
        deadline(),
    ));
    let held = call(control.claim_owned_ordinary(&first.id, old, 60_000, g1, deadline())).unwrap();
    let expiring = call(control.claim_owned_ordinary(&lost.id, old, 20, g1, deadline())).unwrap();

    // Retaining active work never relaxes drain-first, and ordinary handoff
    // still waits for settlement.
    let before = counts(&mut admin);
    assert!(matches!(
        store.handoff_owned_domain(g1, replacement, Retain),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        store.handoff_owned_domain_fresh(g1, "old", Retain),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    call(store.drain_owned_domain(g1));
    assert!(matches!(
        store.handoff_owned_domain(g1, replacement, Settle),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert_eq!(counts(&mut admin), before);

    // Hold the original completion inside its transaction while the explicit
    // retained handoff commits a new generation.
    let bundle = ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Bool(false)),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap();
    let completion = Completion {
        commit: format!("local:{}", held.fence.attempt),
        fence: held.fence.clone(),
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    };
    let mut accept = call(Acceptance::attach(
        socket,
        &config,
        deployment.clone(),
        deadline(),
    ));
    let mut locker = connect(&url);
    let locker_pid = pid(&mut locker);
    let mut lock = locker.transaction().unwrap();
    lock.query_one(
        "SELECT 1 FROM flow_native_v1.invocation WHERE task='first' FOR UPDATE",
        &[],
    )
    .unwrap();
    let (moved, receipt) = thread::scope(|scope| {
        let completing = scope
            .spawn(|| call(accept.complete_installed_inline(&completion, Some(&bundle), deadline)));
        wait_any_blocked(&mut admin, locker_pid);
        let moved = call(store.handoff_owned_domain(g1, replacement, Retain));
        assert!(!completing.is_finished(), "completion was not in flight");
        lock.commit().unwrap();
        (moved, completing.join().unwrap())
    });
    assert_eq!(
        (moved.generation, moved.owner.as_deref(), moved.draining),
        (2, Some(replacement), false)
    );
    assert_eq!(receipt.completion, completion);

    // The stale owner returns: no admission under its old or the new epoch,
    // while its remaining active claim still renews on its own fence.
    let mut stale = call(Control::attach(
        socket,
        &config,
        deployment.clone(),
        deadline(),
    ));
    let attempts = counts(&mut admin).3;
    for (id, who, grant) in [
        (&queued.id, old, g1),
        (&queued.id, old, g2),
        (&successor.id, old, g1),
        (&lost.id, replacement, g2),
        (&first.id, replacement, g2),
        (&queued.id, replacement, g1),
    ] {
        assert!(call(stale.claim_owned_ordinary(id, who, 60_000, grant, deadline())).is_none());
    }
    assert!(matches!(
        store.drain_owned_domain(g1),
        Err(Error::Rejected(Rejection::Stale))
    ));
    assert_eq!(counts(&mut admin).3, attempts);

    // Expiry of the other retained claim uses ordinary recovery; the domain
    // transfer grants no repeat permission.
    thread::sleep(Duration::from_millis(40));
    assert_eq!(call(store.recover_expired(&lost.id)), Recovery::Held);
    assert!(matches!(
        control.renew(&expiring.fence, 60_000, deadline()),
        Err(Error::Rejected(_))
    ));
    assert!(
        call(stale.claim_owned_ordinary(&lost.id, replacement, 60_000, g2, deadline())).is_none()
    );

    // The replacement admits fresh work under its generation, including the
    // successor of a completion accepted after the transfer.
    let dependent =
        call(stale.claim_owned_ordinary(&successor.id, replacement, 60_000, g2, deadline()))
            .unwrap();
    assert_eq!(dependent.predecessors.len(), 1);
    assert_eq!(dependent.predecessors[0].commit, completion.commit);
    let active =
        call(stale.claim_owned_ordinary(&queued.id, replacement, 60_000, g2, deadline())).unwrap();

    // Replacing the incumbent's slot with a fresh incarnation while both its
    // attempts are active leaves the retired incarnation's fences valid.
    call(store.drain_owned_domain(g2));
    assert!(matches!(
        store.handoff_owned_domain_fresh(g2, "replacement", Settle),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    let (fresh_revision, fresh) = call(store.handoff_owned_domain_fresh(g2, "replacement", Retain));
    let fresh_worker = fresh.owner.clone().unwrap();
    assert_eq!((fresh_revision, fresh.generation), (revision + 1, 3));
    assert_ne!(fresh_worker, replacement);
    let g3 = DomainGrant {
        placement_revision: fresh_revision,
        generation: 3,
        ..g1
    };
    for (id, who, grant) in [
        (&queued.id, fresh_worker.as_str(), g3),
        (&successor.id, fresh_worker.as_str(), g3),
        (&queued.id, replacement, g3),
        (&queued.id, replacement, g2),
    ] {
        assert!(call(stale.claim_owned_ordinary(id, who, 60_000, grant, deadline())).is_none());
    }
    assert!(call(stale.renew(&active.fence, 60_000, deadline())) >= active.lease_until_ms);
    for admitted in [dependent, active] {
        let completion = Completion {
            commit: format!("local:{}", admitted.fence.attempt),
            fence: admitted.fence,
            status: OutcomeStatus::Succeeded,
            outcome: bundle.outcome_digest(),
        };
        assert_eq!(
            call(accept.complete_installed_inline(&completion, Some(&bundle), deadline)).completion,
            completion
        );
    }

    assert_eq!(
        admissions(&mut admin),
        vec![
            ("first".into(), old.into(), "complete".into(), 1),
            ("lost".into(), old.into(), "held".into(), 1),
            ("queued".into(), replacement.into(), "complete".into(), 2),
            ("successor".into(), replacement.into(), "complete".into(), 2),
        ]
    );
    assert_eq!(
        call(accept.lookup_preview_inline(&completion, Some(&bundle), deadline())),
        Some(receipt)
    );

    // The retained-active generation history passes the passive restore
    // validator and keeps its generations on the inactive copy.
    call(PostgresTasks::deactivate_local_preview(
        &mut admin,
        &deployment.incarnation,
    ));
    let copy = call(PostgresTasks::stage_local_preview_copy(
        &mut admin,
        &deployment.incarnation,
        None,
    ));
    assert_eq!(
        call(PostgresTasks::validate_local_preview_restore(
            &mut admin,
            &copy.incarnation,
            None
        )),
        copy
    );
    let (_, active, copied) = call(PostgresTasks::inspect_local_preview_owned(&mut admin));
    assert!(!active);
    assert_eq!(copied.revision, fresh_revision);
    assert_eq!(copied.domains["pipeline"].state.generation, 3);
    assert_eq!(
        copied.domains["pipeline"].state.owner.as_deref(),
        Some(fresh_worker.as_str())
    );
}

/// R32-M6-01 owned managed objects: a fixed domain over a local managed-object
/// graph uses the shared placed object plan, claims and verified acceptance.
/// The grant only selects who may admit. Object bytes are verified before
/// the single acceptance; a retained handoff of an in-flight object task
/// keeps its fence, and neither the stale owner nor the replacement can admit
/// a duplicate.
#[test]
#[ignore = "requires a dedicated fresh disposable PostgreSQL 16+ database and Unix socket"]
fn owned_object_domain_accepts_verified_bytes_once_across_retained_handoff() {
    use flow_model::{
        artifact_ref::ArtifactRef,
        ordinary_object::{CodecId, ObjectCodec, ObjectPlan},
    };
    use flow_store::native_artifacts::LocalArtifacts;
    use flow_store_postgres::ActiveTasks::{Retain, Settle};
    use std::os::unix::fs::DirBuilderExt;

    const BYTES: &[u8] = br#"{"rows":[1,2,3],"label":"owned"}"#;
    let url = std::env::var("RUSTFLOW_TEST_POSTGRES_OWNED_OBJECTS").unwrap();
    let socket = std::env::var("RUSTFLOW_TEST_POSTGRES_SOCKET").unwrap();
    let socket = Path::new(&socket);
    let mut config: tokio_postgres::Config = url.parse().unwrap();
    config.ssl_mode(tokio_postgres::config::SslMode::Disable);
    let deadline = || Instant::now() + Duration::from_secs(5);
    let root = std::env::temp_dir().canonicalize().unwrap().join(format!(
        "owned-object-cas-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(&root)
        .unwrap();
    struct Cleanup(std::path::PathBuf);
    impl Drop for Cleanup {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    let _cleanup = Cleanup(root.clone());
    let cas = LocalArtifacts::initialize(&root, NAMESPACE).unwrap();

    let mut admin = connect(&url);
    let mut store = call(PostgresTasks::initialize_local_preview(connect(&url)));
    let deployment = store.deployment().clone();
    let codec = ObjectCodec {
        id: CodecId::Json,
        version: 1,
        max_bytes: 4096,
        module: None,
    };
    // Configured placement also pins trusted pickle; the native acceptance
    // never decodes, it verifies the exact encoded bytes.
    let objects = ObjectPlan {
        outputs: BTreeMap::from([
            ("producer".into(), codec.clone()),
            (
                "sibling".into(),
                ObjectCodec {
                    id: CodecId::Pickle,
                    ..codec.clone()
                },
            ),
        ]),
    };
    let [producer, sibling, consumer] = ["producer", "sibling", "consumer"].map(|name| {
        let mut invocation = task(name);
        invocation.output_contract = PostgresTasks::local_json_output_contract(&objects);
        invocation
    });
    let predecessors = [producer.id.task.clone()];
    let plan = [&producer, &sibling, &consumer].map(|invocation| PreviewSubmission {
        invocation,
        predecessors: if invocation.id == consumer.id {
            &predecessors
        } else {
            &[]
        },
        retry: None,
    });
    let bindings: BTreeMap<_, _> = plan
        .iter()
        .map(|task| {
            let task = &task.invocation.id.task;
            (
                task.clone(),
                TaskPlacement {
                    runtime: None,
                    task: task.clone(),
                    capabilities: ["artifact:managed".into(), "decoder:json-v1".into()].into(),
                },
            )
        })
        .collect();
    let facts = |slot: &str| WorkerFacts {
        slot: slot.into(),
        capabilities: ["artifact:managed".into(), "decoder:json-v1".into()].into(),
        supported: plan
            .iter()
            .map(|task| DefinitionRevision {
                task: task.invocation.id.task.clone(),
                revision: task.invocation.definition.clone(),
            })
            .collect(),
        ..WorkerFacts::default()
    };
    let policy = PolicySnapshot {
        tasks: bindings.keys().cloned().collect(),
        groups: BTreeMap::from([(
            "pipeline".into(),
            TaskGroup {
                tasks: bindings.keys().cloned().collect(),
                ..TaskGroup::default()
            },
        )]),
        workers: BTreeMap::from([
            ("old".into(), facts("old")),
            ("replacement".into(), facts("replacement")),
        ]),
        ..PolicySnapshot::default()
    };
    let domains = BTreeMap::from([("pipeline".into(), spec("pipeline", "old"))]);

    // The scalar entry point refuses an object graph; validation and
    // installation use the placed object pins.
    assert!(matches!(
        store.configure_owned_local_preview(&plan, &bindings, &policy, &domains),
        Err(Error::Rejected(Rejection::Invalid))
    ));
    call(PostgresTasks::validate_owned_local_objects(
        &plan,
        &bindings,
        &policy,
        &domains,
        Some(&objects),
    ));
    assert_eq!(counts(&mut admin), (0, 0, 0, 0));
    let (revision, workers) = call(
        store.configure_owned_local_objects(&plan, &bindings, &policy, &domains, &objects, None),
    );
    let old = workers["old"].as_str();
    let replacement = workers["replacement"].as_str();
    let (reopened, cut) = call(store.reopen_owned_local_objects(
        &plan,
        &bindings,
        &policy,
        &domains,
        revision,
        Some(&objects),
    ));
    assert_eq!(reopened.revision, revision);
    assert_eq!(cut.len(), plan.len());
    // An owned object graph cannot be reopened as a scalar graph, nor can
    // shared placement replace its policy.
    assert!(
        store
            .reopen_owned_local_objects(&plan, &bindings, &policy, &domains, revision, None)
            .is_err()
    );
    assert!(matches!(
        store.configure_local_json_placement(
            &plan,
            &bindings,
            Some((revision, &cut)),
            &policy,
            &objects,
            None
        ),
        Err(Error::Rejected(Rejection::Conflict))
    ));

    let g1 = DomainGrant {
        domain: "pipeline",
        placement_revision: revision,
        generation: 1,
    };
    let g2 = DomainGrant {
        generation: 2,
        ..g1
    };
    let mut control = call(Control::attach(
        socket,
        &config,
        deployment.clone(),
        deadline(),
    ));
    // Shared object claims and ungranted claims miss; only the grant admits.
    assert!(
        call(control.claim_placed_json(&producer.id, old, 60_000, revision, deadline())).is_none()
    );
    assert!(call(store.claim(&producer.id, old, 60_000)).is_none());
    assert!(
        call(control.claim_owned_ordinary(&producer.id, replacement, 60_000, g1, deadline()))
            .is_none()
    );
    let admitted =
        call(control.claim_owned_ordinary(&producer.id, old, 60_000, g1, deadline())).unwrap();

    // Drain-first; ordinary handoff still waits for the in-flight object task.
    call(store.drain_owned_domain(g1));
    assert!(matches!(
        store.handoff_owned_domain(g1, replacement, Settle),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    let moved = call(store.handoff_owned_domain(g1, replacement, Retain));
    assert_eq!(
        (moved.generation, moved.owner.as_deref(), moved.draining),
        (2, Some(replacement), false)
    );
    let attempts = counts(&mut admin).3;
    for (id, who, grant) in [
        (&sibling.id, old, g1),
        (&sibling.id, old, g2),
        (&producer.id, replacement, g2),
        (&consumer.id, replacement, g2),
    ] {
        assert!(call(control.claim_owned_ordinary(id, who, 60_000, grant, deadline())).is_none());
    }
    assert_eq!(counts(&mut admin).3, attempts);

    // The retained attempt renews and publishes on its original fence. Its
    // managed bytes are verified before the one acceptance.
    assert!(call(control.renew(&admitted.fence, 60_000, deadline())) >= admitted.lease_until_ms);
    let reference = ArtifactRef::local(NAMESPACE, &blob_digest(BYTES), BYTES.len() as u64).unwrap();
    let bundle = ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Artifact(reference.clone())),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap();
    let completion = Completion {
        commit: format!("local:{}", admitted.fence.attempt),
        fence: admitted.fence.clone(),
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    };
    let mut accept = call(Acceptance::attach(
        socket,
        &config,
        deployment.clone(),
        deadline(),
    ));
    let mut readback = call(Acceptance::attach(
        socket,
        &config,
        deployment.clone(),
        deadline(),
    ));
    let receipts = |admin: &mut Client| -> i64 {
        admin
            .query_one("SELECT count(*) FROM flow_native_v1.acceptance", &[])
            .unwrap()
            .get(0)
    };
    assert!(matches!(
        accept.complete_preview_json_object(
            &completion,
            &bundle,
            (&cas, 4096),
            true,
            deadline(),
            deadline
        ),
        Err(Error::Artifact(_))
    ));
    assert_eq!(receipts(&mut admin), 0);
    assert_eq!(cas.install(BYTES, 4096, deadline()).unwrap(), reference);
    let receipt = call(accept.complete_preview_json_object(
        &completion,
        &bundle,
        (&cas, 4096),
        true,
        deadline(),
        deadline,
    ));
    assert_eq!(receipt.completion, completion);
    assert_eq!(
        call(readback.lookup_preview_json(&completion, Some(&bundle), true, deadline())),
        Some(receipt.clone())
    );
    // A different result on the same fence is not a second acceptance.
    let other = ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Bool(true)),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap();
    assert!(
        accept
            .complete_preview_json_inline(
                &Completion {
                    outcome: other.outcome_digest(),
                    ..completion.clone()
                },
                Some(&other),
                true,
                deadline(),
            )
            .is_err()
    );
    assert_eq!(receipts(&mut admin), 1);

    // The replacement admits the consumer once under its generation, pinned
    // to the original producer receipt.
    let dependent =
        call(control.claim_owned_ordinary(&consumer.id, replacement, 60_000, g2, deadline()))
            .unwrap();
    assert_eq!(dependent.predecessors.len(), 1);
    assert_eq!(dependent.predecessors[0].commit, completion.commit);
    assert!(
        call(control.claim_owned_ordinary(&consumer.id, replacement, 60_000, g2, deadline()))
            .is_none()
    );
    let next = call(control.claim_owned_ordinary(&sibling.id, replacement, 60_000, g2, deadline()))
        .unwrap();
    assert_eq!(next.fence.epoch, 1);
    const PICKLED: &[u8] = b"\x80\x05\x95\x07\x00\x00\x00\x00\x00\x00\x00]\x94(K\x01K\x02e.";
    let pickled = cas.install(PICKLED, 4096, deadline()).unwrap();
    let pickle_bundle = ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Artifact(pickled)),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap();
    let pickle_completion = Completion {
        commit: format!("local:{}", next.fence.attempt),
        fence: next.fence.clone(),
        status: OutcomeStatus::Succeeded,
        outcome: pickle_bundle.outcome_digest(),
    };
    // The refused duplicate retired the first acceptance session.
    let mut accept = call(Acceptance::attach(
        socket,
        &config,
        deployment.clone(),
        deadline(),
    ));
    assert_eq!(
        call(accept.complete_preview_json_object(
            &pickle_completion,
            &pickle_bundle,
            (&cas, 4096),
            true,
            deadline(),
            deadline,
        ))
        .completion,
        pickle_completion
    );
    assert_eq!(
        admissions(&mut admin),
        [
            ("consumer".into(), replacement.into(), "active".into(), 2),
            ("producer".into(), old.into(), "complete".into(), 1),
            ("sibling".into(), replacement.into(), "complete".into(), 2),
        ]
    );
    assert_eq!(receipts(&mut admin), 2);
    // There is no passive copy validator for owned object graphs yet.
    assert!(matches!(
        PostgresTasks::local_preview_recovery_status(&mut admin),
        Err(Error::UnsupportedFormat)
    ));
}
