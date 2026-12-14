use super::*;
use flow_core::worker_policy::{GroupScope, GroupSelector, TaskGroup, TaskSelection};
use flow_store_postgres::{
    DomainGrant, DomainSpec,
    owned_control::{Acceptance, Control},
};
use std::{path::Path, time::Instant};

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
        store.handoff_owned_domain("pipeline", 1, replacement),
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
        let drain = scope.spawn(|| call(drainer.drain_owned_domain("pipeline", 1)));
        wait_blocked(&mut admin, drain_pid, claim_pid);
        lock.commit().unwrap();
        (claim.join().unwrap().unwrap(), drain.join().unwrap())
    });
    assert!(drained.draining && drained.generation == 1 && drained.owner.as_deref() == Some(old));
    assert_eq!(call(store.drain_owned_domain("pipeline", 1)), drained);
    assert!(call(store.claim_owned_ordinary(&queued.id, old, 60_000, initial)).is_none());
    assert!(matches!(
        store.handoff_owned_domain("pipeline", 1, replacement),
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
            store.handoff_owned_domain("pipeline", 1, worker),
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
        store.handoff_owned_domain("pipeline", 1, replacement)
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
        Some(receipt)
    );
    assert!(matches!(
        store.drain_owned_domain("pipeline", 1),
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
    assert_eq!(counts(&mut admin).3, 3);
    assert!(matches!(
        PostgresTasks::stage_restore(&mut admin, &deployment),
        Err(Error::UnsupportedFormat)
    ));
}
