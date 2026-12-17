use super::*;
use flow_core::worker_policy::{GroupScope, GroupSelector, TaskGroup, TaskSelection};
use flow_store_postgres::{
    DomainGrant, DomainSpec,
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

    let mut reader = call(Acceptance::attach(
        socket,
        &target_config,
        fresh.clone(),
        until(),
    ));
    assert_eq!(
        call(reader.lookup_preview_inline(&accepted, Some(&accepted_bundle), until()))
            .unwrap()
            .completion,
        accepted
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
    assert!(call(reader.lookup_preview_inline(&late, Some(&bundle), until())).is_none());
    let mut writer = call(Acceptance::attach(socket, &target_config, fresh, until()));
    assert!(matches!(
        writer.complete_installed_inline(&late, Some(&bundle), until),
        Err(Error::Rejected(Rejection::Inactive))
    ));
    assert!(call(reader.lookup_preview_inline(&late, Some(&bundle), until())).is_none());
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
        store.handoff_owned_domain(initial, replacement),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        store.handoff_owned_domain_fresh(initial, "old"),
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
        store.handoff_owned_domain(initial, replacement),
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
            store.handoff_owned_domain(initial, worker),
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
        store.handoff_owned_domain(initial, replacement)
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
        store.handoff_owned_domain_fresh(grant("archive", 1), "offline")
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
        store.handoff_owned_domain_fresh(refreshed, "replacement"),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    let dependent_completion = Completion {
        commit: format!("local:{}", dependent.fence.attempt),
        fence: dependent.fence,
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    };
    call(accept.complete_installed_inline(&dependent_completion, Some(&bundle), deadline));
    let (fresh_revision, fresh) = call(store.handoff_owned_domain_fresh(refreshed, "replacement"));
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
