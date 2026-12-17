//! R32-P35 and R32-P36 at the real PostgreSQL claim boundary.
//!
//! Claims share the placement-head row lock and activation locks it
//! exclusively. The fixture makes each real command wait on a row lock held by
//! a separate session, observes the competing real command waiting on it in
//! `pg_blocking_pids`, and only then releases the fixture lock.

use super::*;

const ARTIFACT: &str = "artifact:shared-root";
const DECODER: &str = "decoder:pickle-v1";
const PROJECT: &str = "project:etl";

fn requiring(instance: &str, coordinate: char, definition: String) -> Invocation {
    Invocation {
        definition,
        ..invocation(instance, coordinate)
    }
}

fn denied(
    result: Result<Option<flow_model::native_task::Admission>, Error>,
    expected: &[Ineligible],
) {
    assert!(
        matches!(&result, Err(Error::PlacementDenied(PlacementDenial::Incompatible(reasons)))
            if reasons == expected),
        "unexpected claim result {result:?}"
    );
}

fn rerouted(policy: &PolicySnapshot, pool: &str) -> PolicySnapshot {
    let mut next = policy.clone();
    next.group_routes[0].1.pools = Some(labels([pool]));
    next
}

fn succeed(tasks: &mut PostgresTasks, fence: flow_model::native_task::Fence, commit: &str) {
    let request = Completion {
        fence,
        commit: commit.into(),
        status: OutcomeStatus::Succeeded,
        outcome: digest('f'),
    };
    assert_eq!(tasks.complete(&request).unwrap().completion, request);
}

#[test]
#[ignore = "requires a fresh local PostgreSQL fixture; see worker-policy.md"]
fn route_change_and_capability_exclusion_at_claim() {
    let url = &std::env::var("RUSTFLOW_TEST_POSTGRES").expect("fresh disposable fixture URL");
    let deployment = Deployment {
        namespace: "placement-route-fixture".into(),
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
    let mut reader = client(url);
    reader
        .batch_execute("SET default_transaction_read_only = on")
        .unwrap();
    let reader = PostgresTasks::attach(reader, deployment).unwrap();
    let worker = claimer.register_worker("loader").unwrap();
    let peer = claimer.register_worker("object-loader").unwrap();

    // R32-P35: the selected revision and known object requirements are hard
    // eligibility facts. Denials consume nothing; other work stays eligible.
    let python = TaskPlacement {
        runtime: None,
        task: TASK.into(),
        capabilities: labels(["executor:python"]),
    };
    let object_requirements = labels(["executor:python", ARTIFACT, DECODER, PROJECT]);
    let objects = invocation("object-input", 'b');
    editor
        .submit_placed(
            &objects,
            &TaskPlacement {
                runtime: None,
                task: TASK.into(),
                capabilities: object_requirements.clone(),
            },
        )
        .unwrap();
    let revised = requiring("newer-revision", 'd', digest('e'));
    let plain = invocation("plain", 'f');
    let first = invocation("claim-wins", '1');
    let second = invocation("widened", '2');
    let third = invocation("narrowed", '3');
    for task in [&revised, &plain, &first, &second, &third] {
        editor.submit_placed(task, &python).unwrap();
    }
    let mut policy = policy(&worker, digest('a'));
    let mut facts = policy.workers[&worker].clone();
    facts.slot = "object-loader".into();
    facts.supported.insert(DefinitionRevision {
        task: TASK.into(),
        revision: digest('e'),
    });
    facts.capabilities = object_requirements;
    policy.workers.insert(peer.clone(), facts);
    let v1 = editor.activate_placement(None, &policy).unwrap();

    let missing = [ARTIFACT, DECODER, PROJECT]
        .map(|label| Ineligible::MissingCapability(label.into()))
        .to_vec();
    for (task, reasons) in [
        (&objects, missing),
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
        for _ in 0..2 {
            denied(claimer.claim(&task.id, &worker, 60_000), &reasons);
        }
        assert_ready_without_attempt(&mut observer, task);
    }
    let compatible = claimer.claim(&plain.id, &worker, 60_000).unwrap().unwrap();
    assert_eq!(compatible.invocation, plain);
    assert_eq!(compatible.fence.epoch, 1);
    assert_eq!(
        recorded_revision(&mut observer, &compatible.fence.attempt),
        Some(v1)
    );
    succeed(&mut claimer, compatible.fence, "p35-plain");
    for (task, commit) in [(&objects, "p35-objects"), (&revised, "p35-revised")] {
        let grant = claimer.claim(&task.id, &peer, 60_000).unwrap().unwrap();
        assert_eq!(grant.invocation, *task);
        assert_eq!(grant.fence.epoch, 1);
        assert_eq!(grant.fence.worker_incarnation, peer);
        assert_eq!(
            recorded_revision(&mut observer, &grant.fence.attempt),
            Some(v1)
        );
        succeed(&mut claimer, grant.fence, commit);
    }

    // R32-P36, claim first: the claim holds the shared head lock while it
    // waits for the invocation row. The route edit waits on the claim, and the
    // admitted attempt keeps the revision it validated.
    let moved = rerouted(&policy, "other-pool");
    let mut hold = locker.transaction().unwrap();
    hold.query_one(
        "SELECT 1 FROM flow_native_v1.invocation WHERE (run, revision, task) = ($1, $2, $3) FOR UPDATE",
        &[&first.id.run, &first.id.revision, &first.id.task],
    )
    .unwrap();
    let (admitted, v2) = thread::scope(|scope| {
        let claim = scope.spawn(|| claimer.claim(&first.id, &worker, 60_000));
        wait_blocked(&mut observer, claim_pid, locker_pid);
        let edit = scope.spawn(|| editor.activate_placement(Some(v1), &moved));
        wait_blocked(&mut observer, editor_pid, claim_pid);
        hold.commit().unwrap();
        (
            claim.join().unwrap().unwrap().unwrap(),
            edit.join().unwrap().unwrap(),
        )
    });
    assert_eq!(v2, v1 + 1);
    assert_eq!(admitted.invocation, first);
    assert_eq!(admitted.fence.epoch, 1);
    assert_eq!(
        recorded_revision(&mut observer, &admitted.fence.attempt),
        Some(v1)
    );
    denied(
        claimer.claim(&second.id, &worker, 60_000),
        &[Ineligible::PoolMismatch],
    );
    assert_ready_without_attempt(&mut observer, &second);

    // Edit first: the editor holds the exclusive head lock while it waits on
    // the fixture's worker-row lock, and the claim waits on the editor. The
    // claim then validates the newly committed route in both directions.
    let mut edit_wins = |expected: i64, next: &PolicySnapshot, task: &Invocation| {
        let mut hold = locker.transaction().unwrap();
        hold.query_one(
            "SELECT 1 FROM flow_native_v1.worker WHERE incarnation = $1 FOR UPDATE",
            &[&worker],
        )
        .unwrap();
        thread::scope(|scope| {
            let edit = scope.spawn(|| editor.activate_placement(Some(expected), next));
            wait_blocked(&mut observer, editor_pid, locker_pid);
            let claim = scope.spawn(|| claimer.claim(&task.id, &worker, 60_000));
            wait_blocked(&mut observer, claim_pid, editor_pid);
            hold.commit().unwrap();
            (claim.join().unwrap(), edit.join().unwrap().unwrap())
        })
    };
    let (widened, v3) = edit_wins(v2, &policy, &second);
    let widened = widened.unwrap().unwrap();
    assert_eq!(v3, v2 + 1);
    assert_eq!(widened.invocation, second);
    assert_eq!(widened.fence.epoch, 1);

    // A compatible route inspected before the narrowing edit is stale.
    let cached = reader
        .explain_retained_placement(&third.id, &worker)
        .unwrap()
        .unwrap();
    assert_eq!(cached.placement_revision, Some(v3));
    assert_eq!(cached.policy, RetainedPlacementStatus::Compatible);
    let (narrowed, v4) = edit_wins(v3, &moved, &third);
    assert_eq!(v4, v3 + 1);
    denied(narrowed, &[Ineligible::PoolMismatch]);
    assert_ready_without_attempt(&mut observer, &third);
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
    assert_eq!(
        recorded_revision(&mut observer, &widened.fence.attempt),
        Some(v3)
    );

    // Route edits do not revoke admitted attempts.
    succeed(&mut claimer, admitted.fence, "p36-claim-won");
    succeed(&mut claimer, widened.fence, "p36-widened");
    let v5 = editor.activate_placement(Some(v4), &policy).unwrap();
    let last = claimer.claim(&third.id, &worker, 60_000).unwrap().unwrap();
    assert_eq!(last.fence.epoch, 1);
    assert_eq!(
        recorded_revision(&mut observer, &last.fence.attempt),
        Some(v5)
    );
}
