//! R32-P35 and R32-P36 at the real SQLite claim boundary.
//!
//! Both commands use `BEGIN IMMEDIATE`, so the SQLite writer lock is the
//! linearization point: whichever transaction holds it first decides the policy
//! revision that a claim checks. The fixtures pause one real transaction at its
//! commit, while it still holds the writer lock, and release it only after the
//! competing real command has reported `SQLITE_BUSY` to its busy handler.

use super::*;

const ARTIFACT: &str = "artifact:shared-root";
const DECODER: &str = "decoder:pickle-v1";
const PROJECT: &str = "project:etl";

fn placed(
    store: &mut SqliteTaskStore,
    instance: &str,
    definition: &str,
    capabilities: BTreeSet<String>,
) -> Invocation {
    let invocation = Invocation {
        id: InvocationId {
            run: "one-run".into(),
            revision: "run-v1".into(),
            task: instance.into(),
        },
        definition: definition.into(),
        inputs: blob_digest(instance.as_bytes()),
        output_contract: blob_digest(b"output contract"),
        loss_policy: LossPolicy::Hold,
    };
    store
        .submit_placed(
            &invocation,
            &TaskPlacement {
                runtime: None,
                task: LOAD.into(),
                capabilities,
            },
        )
        .unwrap();
    invocation
}

fn rerouted(policy: &PolicySnapshot, pool: &str) -> PolicySnapshot {
    let mut next = policy.clone();
    next.group_routes[0].1.pools = Some(labels([pool]));
    next
}

fn denied(result: Result<Option<Admission>>, expected: &[Ineligible]) {
    assert!(
        matches!(&result, Err(CommandError::PlacementDenied(PlacementDenial::Incompatible(reasons)))
            if reasons == expected),
        "unexpected claim result {result:?}"
    );
}

/// The claim holds the writer lock first; activation waits behind it.
fn claim_wins(
    admin: &mut SqliteTaskStore,
    claimer: &mut SqliteTaskStore,
    expected: i64,
    next: &PolicySnapshot,
    task: &InvocationId,
    worker: &str,
) -> (Result<Option<Admission>>, i64) {
    let (in_commit, claim_in_commit) = mpsc::channel();
    let (blocked, editor_is_blocked) = mpsc::channel();
    let (claim_returned, committed) = mpsc::channel();
    claimer
        .conn
        .commit_hook(Some(move || {
            in_commit.send(()).is_err() || editor_is_blocked.recv_timeout(RACE_TIMEOUT).is_err()
        }))
        .unwrap();
    let result = thread::scope(|scope| {
        let claim = scope.spawn(|| {
            let result = claimer.claim(task, worker, 60_000);
            let _ = claim_returned.send(());
            result
        });
        claim_in_commit.recv_timeout(RACE_TIMEOUT).unwrap();
        CLAIM_CONTENTION.with(|state| state.replace(Some(Contention { blocked, committed })));
        admin
            .conn
            .busy_handler(Some(wait_for_policy_commit))
            .unwrap();
        let edit = admin.activate_placement(Some(expected), next);
        (claim.join().unwrap(), edit.unwrap())
    });
    claimer.conn.commit_hook(None::<fn() -> bool>).unwrap();
    admin.conn.busy_timeout(Duration::from_secs(5)).unwrap();
    assert!(CLAIM_CONTENTION.with(|state| state.borrow().is_none()));
    result
}

/// Activation holds the writer lock first; the claim waits behind it.
fn edit_wins(
    admin: &mut SqliteTaskStore,
    claimer: &mut SqliteTaskStore,
    expected: i64,
    next: &PolicySnapshot,
    task: &InvocationId,
    worker: &str,
) -> (Result<Option<Admission>>, i64) {
    let (editing, edit_in_commit) = mpsc::channel();
    let (blocked, claim_is_blocked) = mpsc::channel();
    let (edit_returned, committed) = mpsc::channel();
    admin
        .conn
        .commit_hook(Some(move || {
            editing.send(()).is_err() || claim_is_blocked.recv_timeout(RACE_TIMEOUT).is_err()
        }))
        .unwrap();
    let result = thread::scope(|scope| {
        let edit = scope.spawn(|| {
            let result = admin.activate_placement(Some(expected), next);
            let _ = edit_returned.send(());
            result
        });
        edit_in_commit.recv_timeout(RACE_TIMEOUT).unwrap();
        CLAIM_CONTENTION.with(|state| state.replace(Some(Contention { blocked, committed })));
        claimer
            .conn
            .busy_handler(Some(wait_for_policy_commit))
            .unwrap();
        let claim = claimer.claim(task, worker, 60_000);
        (claim, edit.join().unwrap().unwrap())
    });
    admin.conn.commit_hook(None::<fn() -> bool>).unwrap();
    claimer.conn.busy_timeout(Duration::from_secs(5)).unwrap();
    assert!(CLAIM_CONTENTION.with(|state| state.borrow().is_none()));
    result
}

/// R32-P35: an excluded task revision or missing object decoder, project or
/// artifact-access capability is explained and consumes no dispatch, while the
/// same worker keeps claiming compatible work and a compatible peer later takes
/// the first attempt of the denied invocations.
#[test]
fn excluded_revision_and_object_capabilities_consume_no_admission() {
    let scratch = Scratch::new("placement-p35");
    let path = scratch.path().join("tasks.db");
    let mut admin = SqliteTaskStore::initialize(&path, "deployment").unwrap();
    let mut claimer = SqliteTaskStore::open(&path).unwrap();
    let worker = claimer.register_worker("loader").unwrap();
    let peer = claimer.register_worker("object-loader").unwrap();
    let current = blob_digest(b"pipeline.load executable v1");
    let newer = blob_digest(b"pipeline.load executable v2");
    let object_requirements = labels(["executor:python", ARTIFACT, DECODER, PROJECT]);
    let objects = placed(
        &mut admin,
        "object-input",
        &current,
        object_requirements.clone(),
    );
    let revised = placed(
        &mut admin,
        "newer-revision",
        &newer,
        labels(["executor:python"]),
    );
    let plain = placed(&mut admin, "plain", &current, labels(["executor:python"]));

    let mut policy = snapshot(&worker, &current);
    let mut facts = policy.workers[&worker].clone();
    facts.slot = "object-loader".into();
    facts.supported.insert(DefinitionRevision {
        task: LOAD.into(),
        revision: newer.clone(),
    });
    facts.capabilities = object_requirements;
    policy.workers.insert(peer.clone(), facts);
    let v1 = admin.activate_placement(None, &policy).unwrap();

    let reader = SqliteTaskStore::open_read_only(&path).unwrap();
    let missing = [ARTIFACT, DECODER, PROJECT]
        .map(|label| Ineligible::MissingCapability(label.into()))
        .to_vec();
    for (task, reasons) in [
        (&objects, missing.clone()),
        (&revised, vec![Ineligible::UnsupportedRevision]),
    ] {
        let report = reader
            .explain_retained_placement(&task.id, &worker)
            .unwrap()
            .unwrap();
        assert_eq!(report.placement_revision, Some(v1));
        assert_eq!(
            report.policy,
            RetainedPlacementStatus::Denied(PlacementDenial::Incompatible(reasons.clone()))
        );
        // A repeated denial is not a retry or a consumed admission.
        for _ in 0..2 {
            denied(claimer.claim(&task.id, &worker, 60_000), &reasons);
        }
        assert_not_dispatched(&reader, &task.id);
    }

    let compatible = claimer.claim(&plain.id, &worker, 60_000).unwrap().unwrap();
    assert_eq!(compatible.invocation, plain);
    assert_eq!(compatible.fence.epoch, 1);
    assert_eq!(
        recorded_policy(&reader, &compatible.fence.attempt),
        Some(v1)
    );
    let mut grants = vec![compatible];
    for task in [&objects, &revised] {
        assert_eq!(
            reader
                .explain_retained_placement(&task.id, &peer)
                .unwrap()
                .unwrap()
                .policy,
            RetainedPlacementStatus::Compatible
        );
        let grant = claimer.claim(&task.id, &peer, 60_000).unwrap().unwrap();
        assert_eq!(grant.invocation, *task);
        assert_eq!(grant.fence.epoch, 1);
        assert_eq!(grant.fence.worker_incarnation, peer);
        assert_eq!(recorded_policy(&reader, &grant.fence.attempt), Some(v1));
        grants.push(grant);
    }
    for (index, grant) in grants.into_iter().enumerate() {
        let request = completion(grant, &format!("p35-{index}"));
        assert_eq!(claimer.complete(&request).unwrap().completion, request);
    }
}

/// R32-P36: a hard route change and a claim linearize on the SQLite writer
/// lock in either order, for narrowing and widening, and a stale inspected
/// route cannot admit work after the change commits.
#[test]
fn route_change_and_claim_linearize_in_either_order() {
    let scratch = Scratch::new("placement-p36");
    let path = scratch.path().join("tasks.db");
    let mut admin = SqliteTaskStore::initialize(&path, "deployment").unwrap();
    let mut claimer = SqliteTaskStore::open(&path).unwrap();
    let worker = claimer.register_worker("loader").unwrap();
    let definition = blob_digest(b"pipeline.load executable v1");
    let python = || labels(["executor:python"]);
    let first = placed(&mut admin, "claim-wins", &definition, python());
    let second = placed(&mut admin, "widened", &definition, python());
    let third = placed(&mut admin, "narrowed", &definition, python());
    let policy = snapshot(&worker, &definition);
    let moved = rerouted(&policy, "other-pool");
    let v1 = admin.activate_placement(None, &policy).unwrap();
    let reader = SqliteTaskStore::open_read_only(&path).unwrap();

    // Claim first: the activation that moves the route waits for the
    // already validated claim, which keeps the revision it checked.
    let (raced, v2) = claim_wins(&mut admin, &mut claimer, v1, &moved, &first.id, &worker);
    let admitted = raced.unwrap().unwrap();
    assert_eq!(v2, v1 + 1);
    assert_eq!(admitted.invocation, first);
    assert_eq!(admitted.fence.epoch, 1);
    assert_eq!(recorded_policy(&reader, &admitted.fence.attempt), Some(v1));
    denied(
        claimer.claim(&second.id, &worker, 60_000),
        &[Ineligible::PoolMismatch],
    );
    assert_not_dispatched(&reader, &second.id);

    // Edit first, widening: the waiting claim checks the newly committed
    // route, not the revision that denied it before it started waiting.
    let (raced, v3) = edit_wins(&mut admin, &mut claimer, v2, &policy, &second.id, &worker);
    let widened = raced.unwrap().unwrap();
    assert_eq!(v3, v2 + 1);
    assert_eq!(widened.invocation, second);
    assert_eq!(widened.fence.epoch, 1);
    assert_eq!(recorded_policy(&reader, &widened.fence.attempt), Some(v3));

    // Edit first, narrowing: a route inspected as compatible before the edit
    // is stale. The waiting claim is denied and consumes no dispatch.
    let cached = reader
        .explain_retained_placement(&third.id, &worker)
        .unwrap()
        .unwrap();
    assert_eq!(cached.placement_revision, Some(v3));
    assert_eq!(cached.policy, RetainedPlacementStatus::Compatible);
    let (raced, v4) = edit_wins(&mut admin, &mut claimer, v3, &moved, &third.id, &worker);
    assert_eq!(v4, v3 + 1);
    denied(raced, &[Ineligible::PoolMismatch]);
    assert_not_dispatched(&reader, &third.id);
    let current = reader
        .explain_retained_placement(&third.id, &worker)
        .unwrap()
        .unwrap();
    assert_eq!(current.placement_revision, Some(v4));
    assert_eq!(
        current.policy,
        RetainedPlacementStatus::Denied(PlacementDenial::Incompatible(vec![
            Ineligible::PoolMismatch
        ]))
    );

    // Route edits do not revoke admitted attempts; each completes on its own
    // fence and keeps its original revision.
    for (grant, revision, commit) in [(admitted, v1, "claim-won"), (widened, v3, "widened")] {
        let request = completion(grant, commit);
        assert_eq!(claimer.complete(&request).unwrap().completion, request);
        assert_eq!(
            recorded_policy(&reader, &request.fence.attempt),
            Some(revision)
        );
    }
    let v5 = admin.activate_placement(Some(v4), &policy).unwrap();
    let last = claimer.claim(&third.id, &worker, 60_000).unwrap().unwrap();
    assert_eq!(last.fence.epoch, 1);
    assert_eq!(recorded_policy(&reader, &last.fence.attempt), Some(v5));
}
