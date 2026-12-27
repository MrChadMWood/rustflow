//! Engine maintenance: claims, leases and epoch fences of maintenance jobs,
//! `last_seen_at_ms`, the `workers.reap` step and the schema's worker
//! delete guard, on every backend.

use super::*;
use crate::maintenance::{DEFAULT_WORKER_IDLE_MS, MAX_REAP_INTERVAL_MS, MaintenanceSettings};
use std::collections::BTreeSet;

pub(super) fn cases<B: Backend>() -> Vec<Case<B>> {
    vec![
        (
            "a_maintenance_job_is_leased_to_exactly_one_worker_under_an_epoch",
            one_claim_under_an_epoch,
        ),
        (
            "a_late_maintenance_completion_from_an_earlier_epoch_is_refused",
            late_completion_refused,
        ),
        (
            "workers_reap_removes_only_drained_or_idle_unreferenced_registrations",
            reap_removes_only_idle_unreferenced,
        ),
        (
            "workers_reap_steps_are_bounded_and_roll_forward_from_the_cursor",
            reap_is_bounded,
        ),
        (
            "a_worker_without_maintenance_kinds_or_draining_claims_no_job",
            no_kinds_no_claim,
        ),
        (
            "last_seen_is_recorded_by_claims_and_renewals_once_per_resolution",
            last_seen_resolution,
        ),
        (
            "the_schema_refuses_to_delete_a_worker_an_attempt_or_domain_names",
            referenced_delete_refused,
        ),
        (
            "a_worker_claims_only_the_maintenance_its_roles_hold",
            roles_guard_maintenance,
        ),
        (
            "with_strict_maintenance_only_a_declared_role_claims_a_job",
            strict_maintenance,
        ),
        (
            "every_maintenance_kind_has_a_job_and_kinds_without_a_step_are_never_claimed",
            unimplemented_never_claimed,
        ),
    ]
}

fn unimplemented_never_claimed<B: Backend>(h: &mut Harness<B>) {
    let mut e = engine(h);
    let worker = e.register_worker("w", "h").unwrap();
    let status = e.maintenance().unwrap();
    let kinds: Vec<MaintenanceKind> = status.jobs.iter().map(|job| job.kind).collect();
    assert_eq!(
        kinds,
        MaintenanceKind::ALL,
        "one job per kind, in kind order"
    );
    let unimplemented: Vec<MaintenanceKind> = MaintenanceKind::ALL
        .iter()
        .copied()
        .filter(|kind| !kind.implemented())
        .collect();
    assert_eq!(unimplemented.len(), 2);
    for job in &status.jobs {
        // Due from init, but never claimable without a step;
        // `retention.runs`, `retention.values` and `retention.automation`
        // have no work without a policy, `artifacts.sweep` none while `orphans.sweep` is off, nor
        // `catalog.export`, `lineage.emit` or `history.export` without a
        // destination of its kind.
        assert!(job.due_at_ms <= status.now_ms);
        assert_eq!(
            status.claimable(job),
            job.kind == MaintenanceKind::WorkersReap,
            "{:?}",
            job.kind
        );
    }
    // Asked for only those kinds, or for every kind, across due times.
    assert_eq!(
        e.claim_maintenance(&worker, &unimplemented, LEASE).unwrap(),
        None
    );
    for _ in 0..3 {
        while let Some(claim) = e
            .claim_maintenance(&worker, MaintenanceKind::ALL, LEASE)
            .unwrap()
        {
            assert!(claim.fence.kind.implemented(), "{:?}", claim.fence.kind);
            e.complete_maintenance(&claim.fence).unwrap();
        }
        h.controls.advance(MAX_REAP_INTERVAL_MS + SLACK);
    }
    let after = e.maintenance().unwrap();
    for job in after.jobs.iter().filter(|job| !job.kind.implemented()) {
        assert_eq!((job.epoch, job.state), (0, MaintenanceState::Idle));
    }
}

const REAP: &[MaintenanceKind] = &[MaintenanceKind::WorkersReap];
/// An idle age far from every real-clock boundary the cases cross.
const IDLE: i64 = 20 * SLACK;

fn settings() -> MaintenanceSettings {
    MaintenanceSettings {
        worker_idle_ms: IDLE,
        ..MaintenanceSettings::default()
    }
}

fn engine<B: Backend>(h: &mut Harness<B>) -> E<B> {
    let mut e = h.engine();
    e.set_maintenance(settings()).unwrap();
    e
}

fn job<S: Store>(e: &mut Engine<S>) -> MaintenanceJobRow {
    let status = e.maintenance().unwrap();
    assert_eq!(status.jobs.len(), MaintenanceKind::ALL.len());
    status
        .jobs
        .into_iter()
        .find(|job| job.kind == MaintenanceKind::WorkersReap)
        .expect("a workers.reap job")
}

fn stale<T: std::fmt::Debug>(result: Result<T>) {
    assert!(
        matches!(result, Err(Error::Rejected(Rejection::Stale))),
        "expected a stale refusal, got {result:?}"
    );
}

fn registered<S: Store>(e: &mut Engine<S>) -> BTreeSet<String> {
    e.workers(None, MAX_DISCOVERY_PAGE)
        .unwrap()
        .into_iter()
        .map(|row| row.incarnation)
        .collect()
}

fn one_claim_under_an_epoch<B: Backend>(h: &mut Harness<B>) {
    let mut e = engine(h);
    // The row exists from init: due, never claimed.
    let initial = job(&mut e);
    assert_eq!(initial.kind, MaintenanceKind::WorkersReap);
    assert_eq!(initial.scope, MAINTENANCE_SCOPE);
    assert_eq!((initial.state, initial.epoch), (MaintenanceState::Idle, 0));
    assert_eq!((initial.owner, initial.lease_until_ms), (None, None));
    assert_eq!(initial.last_success_at_ms, None);

    let a = e.register_worker("a", "h").unwrap();
    let b = e.register_worker("b", "h").unwrap();
    let claim = e.claim_maintenance(&a, REAP, LEASE).unwrap().expect("due");
    assert_eq!(claim.fence.epoch, 1);
    assert_eq!(claim.fence.worker_incarnation, a);
    assert!(claim.overdue_ms >= 0);
    // Another worker and another handle find it leased.
    assert_eq!(e.claim_maintenance(&b, REAP, LEASE).unwrap(), None);
    let mut other = engine(h);
    assert_eq!(other.claim_maintenance(&b, REAP, LEASE).unwrap(), None);
    let leased = job(&mut other);
    assert_eq!(leased.state, MaintenanceState::Leased);
    assert_eq!(leased.owner.as_deref(), Some(a.as_str()));
    assert_eq!(leased.lease_until_ms, Some(claim.lease_until_ms));
    // Renewal extends the lease of the current fence only.
    h.controls.advance(SLACK);
    let renewed = e.renew_maintenance(&claim.fence, LEASE).unwrap();
    assert!(renewed >= claim.lease_until_ms + SLACK);
    let mut forged = claim.fence.clone();
    forged.worker_incarnation = b.clone();
    stale(e.renew_maintenance(&forged, LEASE));
    forged = claim.fence.clone();
    forged.epoch = 2;
    stale(e.complete_maintenance(&forged));

    let step = e.complete_maintenance(&claim.fence).unwrap();
    assert_eq!(
        (step.kind, step.epoch, step.more),
        (MaintenanceKind::WorkersReap, 1, false)
    );
    assert!(step.items.is_empty());
    let done = job(&mut e);
    assert_eq!((done.state, done.epoch), (MaintenanceState::Idle, 1));
    assert_eq!((done.owner, done.lease_until_ms), (None, None));
    assert_eq!(done.due_at_ms, step.due_at_ms);
    let finished = done.last_success_at_ms.expect("recorded");
    assert_eq!(
        done.due_at_ms - finished,
        settings().interval_ms(MaintenanceKind::WorkersReap)
    );
    // A completed fence is spent, and the job is not due again yet.
    stale(e.complete_maintenance(&claim.fence));
    assert_eq!(e.claim_maintenance(&b, REAP, LEASE).unwrap(), None);
    h.controls
        .advance(settings().interval_ms(MaintenanceKind::WorkersReap) + SLACK);
    let next = e
        .claim_maintenance(&b, REAP, LEASE)
        .unwrap()
        .expect("due again");
    assert_eq!(next.fence.epoch, 2);
}

fn late_completion_refused<B: Backend>(h: &mut Harness<B>) {
    let mut e = engine(h);
    let a = e.register_worker("a", "h").unwrap();
    let b = e.register_worker("b", "h").unwrap();
    let idle = e.register_worker("idle", "h").unwrap();
    let first = e.claim_maintenance(&a, REAP, LEASE).unwrap().expect("due");
    // The lease ends with nobody recovering anything.
    h.controls.advance(i64::from(LEASE) + IDLE + SLACK);
    stale(e.renew_maintenance(&first.fence, LEASE));
    stale(e.complete_maintenance(&first.fence));
    // Every registration is unseen since it registered; the claimer never
    // reaps itself, so `b` removes `a` and `idle`.
    let second = e
        .claim_maintenance(&b, REAP, LEASE)
        .unwrap()
        .expect("lease ended");
    assert_eq!(second.fence.epoch, first.fence.epoch + 1);
    // The earlier epoch stays refused while the later one holds the lease.
    stale(e.complete_maintenance(&first.fence));
    assert_eq!(job(&mut e).owner.as_deref(), Some(b.as_str()));
    let step = e.complete_maintenance(&second.fence).unwrap();
    assert_eq!(step.epoch, 2);
    let mut removed = step.items.clone();
    removed.sort();
    let mut expected = vec![a.clone(), idle];
    expected.sort();
    assert_eq!(removed, expected);
    // A late completion after the later one finished changes nothing.
    stale(e.complete_maintenance(&first.fence));
    let done = job(&mut e);
    assert_eq!((done.epoch, done.total_items, done.last_items), (2, 2, 2));
    assert_eq!(registered(&mut e), BTreeSet::from([b]));
}

fn reap_removes_only_idle_unreferenced<B: Backend>(h: &mut Harness<B>) {
    let mut e = engine(h);
    e.publish_policy(
        &crate::eligibility::PolicySpec::parse(
            serde_json::json!({"domains": {"ledger": {"members": {"tasks": ["post"]}}}})
                .to_string()
                .as_bytes(),
        )
        .unwrap(),
        None,
    )
    .unwrap();
    let run = e
        .submit(&plan_of(vec![task("work")]), &request("reap"))
        .unwrap();
    let idle: Vec<String> = (0..3)
        .map(|n| e.register_worker(&format!("idle{n}"), "h").unwrap())
        .collect();
    let ran = e.register_worker("ran", "h").unwrap();
    let owner = e.register_worker("owner", "h").unwrap();
    let live = e.register_worker("live", "h").unwrap();
    let drained = e.register_worker("drained", "h").unwrap();
    let reaper = e.register_worker("reaper", "h").unwrap();
    // An attempt names `ran`; `owner` owns a domain; `drained` is fresh but drained.
    let admission = admit(&mut e, &ran, &id(&run, "work"));
    e.complete(&succeed(&admission, "c-work")).unwrap();
    e.assign_domain("ledger", Some(&owner)).unwrap();
    e.drain_worker(&drained).unwrap();

    // Nothing but the drained registration is idle yet.
    let claim = e
        .claim_maintenance(&reaper, REAP, LEASE)
        .unwrap()
        .expect("due");
    let step = e.complete_maintenance(&claim.fence).unwrap();
    assert_eq!(step.items, vec![drained.clone()]);

    // Past the idle age; `live` and the reaper are seen again by claims.
    h.controls.advance(IDLE + SLACK);
    assert!(
        e.claim(&live, &Selector::default(), LEASE)
            .unwrap()
            .is_none()
    );
    assert!(
        e.claim(&reaper, &Selector::default(), LEASE)
            .unwrap()
            .is_none()
    );
    h.controls
        .advance(settings().interval_ms(MaintenanceKind::WorkersReap));
    let claim = e
        .claim_maintenance(&reaper, REAP, LEASE)
        .unwrap()
        .expect("due");
    let step = e.complete_maintenance(&claim.fence).unwrap();
    let mut expected = idle.clone();
    expected.sort();
    assert_eq!(step.items, expected);
    assert!(!step.more);
    assert_eq!(
        registered(&mut e),
        BTreeSet::from([ran.clone(), owner.clone(), live, reaper.clone()])
    );
    let done = job(&mut e);
    assert_eq!((done.last_items, done.total_items), (3, 4));

    // A registration with an attempt stays however long it is unseen, and
    // so does a domain owner; released, the owner is reapable.
    h.controls.advance(IDLE + SLACK);
    e.assign_domain("ledger", None).unwrap();
    let claim = e
        .claim_maintenance(&reaper, REAP, LEASE)
        .unwrap()
        .expect("due");
    let step = e.complete_maintenance(&claim.fence).unwrap();
    assert!(step.items.contains(&owner) && !step.items.contains(&ran));
    assert!(!step.items.contains(&reaper));
    assert!(registered(&mut e).contains(&ran));
}

fn reap_is_bounded<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    e.set_maintenance(MaintenanceSettings {
        worker_idle_ms: IDLE,
        batch: 2,
        ..MaintenanceSettings::default()
    })
    .unwrap();
    let idle: BTreeSet<String> = (0..5)
        .map(|n| e.register_worker(&format!("idle{n}"), "h").unwrap())
        .collect();
    h.controls.advance(IDLE + SLACK);
    let reaper = e.register_worker("reaper", "h").unwrap();
    let mut removed = BTreeSet::new();
    let mut steps = 0;
    loop {
        let claim = e
            .claim_maintenance(&reaper, REAP, LEASE)
            .unwrap()
            .expect("a step that leaves work leaves the job due");
        let step = e.complete_maintenance(&claim.fence).unwrap();
        steps += 1;
        assert!(step.items.len() <= 2);
        removed.extend(step.items);
        if !step.more {
            break;
        }
        assert!(
            steps < 4,
            "six registrations take at most three pages of two"
        );
    }
    assert_eq!(removed, idle);
    assert_eq!(registered(&mut e), BTreeSet::from([reaper.clone()]));
    let done = job(&mut e);
    assert_eq!((done.cursor, done.total_items), (None, 5));
    assert_eq!(e.claim_maintenance(&reaper, REAP, LEASE).unwrap(), None);
}

fn no_kinds_no_claim<B: Backend>(h: &mut Harness<B>) {
    let mut e = engine(h);
    let worker = e.register_worker("w", "h").unwrap();
    assert_eq!(e.claim_maintenance(&worker, &[], LEASE).unwrap(), None);
    assert_eq!(job(&mut e).epoch, 0);
    let unknown = "0".repeat(32);
    assert_eq!(e.claim_maintenance(&unknown, REAP, LEASE).unwrap(), None);
    e.drain_worker(&worker).unwrap();
    assert_eq!(e.claim_maintenance(&worker, REAP, LEASE).unwrap(), None);
    assert_eq!(job(&mut e).state, MaintenanceState::Idle);
    // Settings are validated.
    assert!(matches!(
        e.set_maintenance(MaintenanceSettings {
            worker_idle_ms: 0,
            ..MaintenanceSettings::default()
        }),
        Err(Error::Rejected(Rejection::Invalid))
    ));
    assert_eq!(
        MaintenanceSettings::default().worker_idle_ms,
        DEFAULT_WORKER_IDLE_MS
    );
}

fn last_seen_resolution<B: Backend>(h: &mut Harness<B>) {
    let mut e = engine(h);
    let run = e
        .submit(&plan_of(vec![task("work")]), &request("seen"))
        .unwrap();
    let worker = e.register_worker("w", "h").unwrap();
    let seen = |e: &mut E<B>| {
        e.worker(&worker)
            .unwrap()
            .expect("registered")
            .last_seen_at_ms
    };
    let registered_at = e.worker(&worker).unwrap().unwrap().registered_at_ms;
    assert_eq!(seen(&mut e), registered_at);
    let resolution = settings().seen_resolution_ms();
    // A poll within one resolution writes nothing.
    assert!(resolution > SLACK);
    let long = 3_000_000;
    let admission = e
        .claim(&worker, &Selector::only(&id(&run, "work")), long)
        .unwrap()
        .expect("admitted");
    assert_eq!(seen(&mut e), registered_at);
    // A renewal past the resolution records the sighting.
    h.controls.advance(resolution + SLACK);
    e.renew(&admission.fence, long).unwrap();
    let renewed = seen(&mut e);
    assert!(renewed >= registered_at + resolution + SLACK);
    e.complete(&succeed(&admission, "c-seen")).unwrap();
    // An idle claim past the resolution records it too.
    h.controls.advance(resolution + SLACK);
    assert!(
        e.claim(&worker, &Selector::default(), LEASE)
            .unwrap()
            .is_none()
    );
    assert!(seen(&mut e) >= renewed + resolution + SLACK);
}

fn referenced_delete_refused<B: Backend>(h: &mut Harness<B>) {
    let mut e = engine(h);
    e.publish_policy(
        &crate::eligibility::PolicySpec::parse(
            serde_json::json!({"domains": {"ledger": {"members": {"tasks": ["post"]}}}})
                .to_string()
                .as_bytes(),
        )
        .unwrap(),
        None,
    )
    .unwrap();
    let run = e
        .submit(&plan_of(vec![task("work")]), &request("guard"))
        .unwrap();
    let ran = e.register_worker("ran", "h").unwrap();
    let owner = e.register_worker("owner", "h").unwrap();
    let free = e.register_worker("free", "h").unwrap();
    admit(&mut e, &ran, &id(&run, "work"));
    e.assign_domain("ledger", Some(&owner)).unwrap();
    let mut store = h.connect();
    for (incarnation, why) in [(&ran, "an attempt names it"), (&owner, "it owns a domain")] {
        let mut tx = store.begin(Intent::Write).unwrap();
        let refused = tx.apply(vec![Mutation::DeleteWorker {
            incarnation: incarnation.clone(),
        }]);
        assert!(
            matches!(refused, Err(StoreError::Conflict(_))),
            "deleting a worker {why} must be refused, got {refused:?}"
        );
    }
    let mut tx = store.begin(Intent::Write).unwrap();
    assert!(matches!(
        tx.apply(vec![Mutation::DeleteWorker {
            incarnation: "f".repeat(32),
        }]),
        Err(StoreError::Conflict(_))
    ));
    drop(tx);
    // Nothing above was deleted; the unreferenced registration may go.
    let mut tx = store.begin(Intent::Write).unwrap();
    tx.apply(vec![Mutation::DeleteWorker {
        incarnation: free.clone(),
    }])
    .unwrap();
    assert_eq!(tx.commit().unwrap(), CommitOutcome::Committed);
    assert_eq!(registered(&mut e), BTreeSet::from([ran, owner]));
}

/// The role guard of `kind` in a worker's inspection.
fn inspected<S: Store>(e: &mut Engine<S>, worker: &str) -> Option<&'static str> {
    let found = e
        .inspect_worker(worker, None, None, 1)
        .unwrap()
        .expect("registered");
    let (_, refusal) = found
        .maintenance
        .iter()
        .find(|(kind, _)| *kind == MaintenanceKind::WorkersReap)
        .expect("every kind is inspected");
    refusal.as_ref().map(crate::MaintenanceRefusal::code)
}

fn roles_guard_maintenance<B: Backend>(h: &mut Harness<B>) {
    let mut e = engine(h);
    let tasks = e
        .register_worker_with("tasks", "h", r#"{"roles":["tasks"]}"#)
        .unwrap();
    let automation = e
        .register_worker_with("auto", "h", r#"{"roles":["automation","history"]}"#)
        .unwrap();
    // A tasks-only worker never claims the due job, and says why.
    assert_eq!(e.claim_maintenance(&tasks, REAP, LEASE).unwrap(), None);
    assert_eq!(e.claim_maintenance(&automation, REAP, LEASE).unwrap(), None);
    assert_eq!(job(&mut e).epoch, 0);
    assert_eq!(inspected(&mut e, &tasks), Some("role_not_held"));
    assert_eq!(inspected(&mut e, &automation), Some("role_not_held"));
    // `maintenance`, the kind's family and the kind itself each hold it.
    for (name, roles) in [
        ("maintenance", r#"{"roles":["maintenance"]}"#),
        ("retention", r#"{"roles":["retention"]}"#),
        ("one-kind", r#"{"roles":["maintenance:workers.reap"]}"#),
        ("default", "{}"),
    ] {
        let worker = e.register_worker_with(name, "h", roles).unwrap();
        assert_eq!(inspected(&mut e, &worker), None, "{name}");
        let claim = e
            .claim_maintenance(&worker, REAP, LEASE)
            .unwrap()
            .unwrap_or_else(|| panic!("{name} claims the due job"));
        e.complete_maintenance(&claim.fence).unwrap();
        h.controls
            .advance(settings().interval_ms(MaintenanceKind::WorkersReap) + SLACK);
    }
    // A capability change is a new revision: the next claim uses it.
    e.update_capability(&tasks, r#"{"roles":["tasks","maintenance"]}"#)
        .unwrap();
    assert_eq!(inspected(&mut e, &tasks), None);
    assert!(e.claim_maintenance(&tasks, REAP, LEASE).unwrap().is_some());
    // An unknown role makes the document unreadable: nothing is claimed.
    let odd = e
        .register_worker_with("odd", "h", r#"{"roles":["janitor"]}"#)
        .unwrap();
    assert_eq!(inspected(&mut e, &odd), Some("capability"));
}

fn strict_maintenance<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    e.set_maintenance(MaintenanceSettings {
        strict: true,
        ..settings()
    })
    .unwrap();
    let default = e.register_worker_with("default", "h", "{}").unwrap();
    let all = e
        .register_worker_with("all", "h", r#"{"roles":["all"]}"#)
        .unwrap();
    assert_eq!(e.claim_maintenance(&default, REAP, LEASE).unwrap(), None);
    assert_eq!(
        inspected(&mut e, &default),
        Some("strict_requires_declared_role")
    );
    assert_eq!(job(&mut e).epoch, 0);
    // Declaring a role that holds the kind, `all` included, claims it.
    assert_eq!(inspected(&mut e, &all), None);
    assert!(e.claim_maintenance(&all, REAP, LEASE).unwrap().is_some());
    // Another handle without strict sees the same rows differently: the
    // setting is the handle's, until project settings store it.
    let mut lax = engine(h);
    assert_eq!(inspected(&mut lax, &default), None);
}
