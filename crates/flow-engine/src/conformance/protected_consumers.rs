//! Protected consumption on every backend (CAP-04 of
//! `docs/architecture/capture-consumption.md`): a once-only consumer
//! task's applications are its once targets. A lost dispatch is held with
//! the versions it was given admitted to it, never given to another run,
//! and the whole target it records reserved; an old completion is stale;
//! a new run of any id is given only the other versions and waits for the
//! target; releasing the exclusion lets other writers run without
//! dispatching the held one; a consumption result (the target's receipt)
//! reconciles it; `authorise_repeat` keeps its selection and operation,
//! `established_non_start` gives its versions back and `abandon` records
//! them skipped.

use super::consumers::{
    NAME, SUMMARY, consumer, delivery, given, pending, port, produce, states, strings,
};
use super::protected::{lose, repeat, resolution, scoped};
use super::*;
use crate::assets::TaskAssets;
use crate::consumers as engine;
use flow_store_api::consumers::ApplicationState;
use std::collections::BTreeMap;

pub(super) fn cases<B: Backend>() -> Vec<Case<B>> {
    vec![
        (
            "a_once_consumer_needs_no_asset_scope_and_refuses_one",
            validation,
        ),
        (
            "a_lost_once_consumer_holds_its_versions_and_target_until_reconciled",
            held_until_reconciled,
        ),
        (
            "resolutions_decide_what_a_held_consumer_was_given",
            resolutions,
        ),
    ]
}

/// A once-only `apply` consuming `sales:orders` and recording the whole
/// `sales:summary` from its return slot.
fn protected(
    name: &str,
    change: impl FnOnce(&mut crate::partition::ports::ConsumerPort),
) -> PlanSpec {
    let mut plan = consumer(scoped(name, Vec::new(), true), port(change));
    plan.assets.insert(
        name.into(),
        TaskAssets {
            outputs: BTreeMap::from([(SUMMARY.into(), "return".into())]),
            checks: BTreeMap::new(),
            partitions: None,
            expands: None,
        },
    );
    plan
}

fn applications<S: Store>(
    e: &mut Engine<S>,
    name: &str,
) -> Vec<(String, ApplicationState, Option<String>)> {
    let (_, rows) = e.consumer(name, 100).unwrap();
    let mut out: Vec<_> = rows
        .into_iter()
        .map(|row| (row.commit, row.state, row.reason))
        .collect();
    out.sort();
    out
}

fn waits_on_target(verdict: &Verdict, by: &str) -> bool {
    matches!(verdict, Verdict::Wait(Wait::ScopeReserved { task, .. }) if task == by)
}

fn validation<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    e.submit(&protected("apply", |_| {}), &request("ok"))
        .unwrap();
    let mut scoped_plan = protected("apply", |_| {});
    scoped_plan.tasks[0].writes = vec![WriteScope::asset("wh:orders", None)];
    match e.submit(&scoped_plan, &request("scoped")) {
        Err(Error::Invalid(found)) => {
            assert_eq!(found[0].code, crate::plan::ONCE_CONSUMER_TARGETS);
        }
        other => panic!("expected ONCE_CONSUMER_TARGETS, got {other:?}"),
    }
    match e.submit(
        &plan_of(vec![scoped("plain", Vec::new(), true)]),
        &request("plain"),
    ) {
        Err(Error::Invalid(found)) => assert_eq!(found[0].code, "ONCE_WITHOUT_TARGET"),
        other => panic!("expected ONCE_WITHOUT_TARGET, got {other:?}"),
    }
}

/// R32-W10, W13, W14, W20, P16, P29 to P32 at the engine.
fn held_until_reconciled<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    for (at, commit) in ["v1", "v2", "v3"].iter().enumerate() {
        produce(&mut e, &worker, &format!("load-{at}"), commit);
    }
    let plan = protected("apply", |p| {
        p.limit = Some(1);
        p.order = Some("independent".into());
    });
    let first = e.submit(&plan, &request("apply-1")).unwrap();
    let held = id(&first, "apply");
    let lost = lose(h, &mut e, &worker, &held);
    assert_eq!(given(&lost), strings(&["v1"]));
    let operation = delivery(&lost).operation.clone();
    // The lost worker's completion arrives after the hold: stale, nothing
    // changes (P16: the fence holds).
    assert!(e.complete(&succeed(&lost, "late")).is_err());
    assert_eq!(state(&mut e, &held), InvocationState::Held);
    assert_eq!(
        states(&mut e, NAME),
        vec![("v1".into(), ApplicationState::Admitted)]
    );
    // The lease expired but the target stays reserved (W14), and v1 is
    // never pending again (P29).
    assert_eq!(pending(&mut e, NAME), strings(&["v2", "v3"]));
    // A new run id cannot repeat v1 and waits for the target (P30, W13);
    // so does another consumer of the same target.
    let second = e.submit(&plan, &request("apply-2")).unwrap();
    let next = id(&second, "apply");
    assert!(claim(&mut e, &worker, &next).is_none());
    assert!(waits_on_target(&verdict(&mut e, &next, &worker), "apply"));
    let other_plan = protected("other", |_| {});
    let other = e.submit(&other_plan, &request("other-1")).unwrap();
    let other = id(&other, "other");
    assert!(claim(&mut e, &worker, &other).is_none());
    // Releasing the exclusion lets other writers run; the held dispatch
    // is not dispatched again (W20, P32) and keeps v1.
    e.resolve(&resolution(&held, 1, Resolve::ReleaseExclusion))
        .unwrap();
    let admitted = admit(&mut e, &worker, &next);
    assert_eq!(given(&admitted), strings(&["v2"]));
    assert_ne!(delivery(&admitted).operation, operation);
    // `other` waits for `apply-2`'s reservation of the target now.
    assert!(claim(&mut e, &worker, &other).is_none());
    e.complete(&succeed(&admitted, "apply-2")).unwrap();
    let theirs = admit(&mut e, &worker, &other);
    assert_eq!(given(&theirs), strings(&["v1", "v2", "v3"]));
    e.complete(&succeed(&theirs, "other-1")).unwrap();
    assert!(claim(&mut e, &worker, &held).is_none());
    assert_eq!(state(&mut e, &held), InvocationState::Held);
    // The target recorded the held operation: its receipt reconciles it
    // without a second dispatch (W10).
    let invocation = row(&mut e, &held);
    let envelope =
        engine::reconciliation(lost.fence.clone(), &invocation, "txn-7", Some(3)).unwrap();
    let reconcile = resolution(&held, 1, Resolve::ReconcileCompletion(Box::new(envelope)));
    e.resolve(&reconcile).unwrap();
    assert!(e.resolve(&reconcile).unwrap().replayed);
    let different = engine::reconciliation(lost.fence.clone(), &invocation, "txn-8", None).unwrap();
    assert!(
        e.resolve(&resolution(
            &held,
            1,
            Resolve::ReconcileCompletion(Box::new(different))
        ))
        .is_err()
    );
    assert_eq!(state(&mut e, &held), InvocationState::Succeeded);
    let (_, rows) = e.consumer(NAME, 100).unwrap();
    let v1 = rows.iter().find(|row| row.commit == "v1").unwrap();
    assert_eq!(
        (v1.state, v1.receipt.as_deref(), v1.changed_rows),
        (ApplicationState::Confirmed, Some("txn-7"), Some(3))
    );
    // Confirmed versions are never selected again (P31).
    assert_eq!(pending(&mut e, NAME), strings(&["v3"]));
    // A task that reads no consumer port is not reconciled this way.
    let plain = e
        .submit(&plan_of(vec![task("plain")]), &request("plain"))
        .unwrap();
    assert!(
        engine::reconciliation(
            lost.fence.clone(),
            &row(&mut e, &id(&plain, "plain")),
            "t",
            None
        )
        .is_err()
    );
}

/// R32-W19, W25, P33 at the engine: what each resolution does with the
/// held invocation's applications.
fn resolutions<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    produce(&mut e, &worker, "load-1", "v1");
    let plan = protected("apply", |_| {});
    let run = e.submit(&plan, &request("apply-1")).unwrap();
    let held = id(&run, "apply");
    let lost = lose(h, &mut e, &worker, &held);
    // Authorised, the repeat is given the same versions under the same
    // operation identity, so the target can deduplicate it.
    e.resolve(&resolution(&held, lost.fence.epoch, repeat()))
        .unwrap();
    let again = lose(h, &mut e, &worker, &held);
    assert_eq!(delivery(&again), delivery(&lost));
    // Established as never started: the versions are pending again.
    e.resolve(&resolution(
        &held,
        again.fence.epoch,
        Resolve::EstablishedNonStart,
    ))
    .unwrap();
    assert_eq!(
        applications(&mut e, NAME),
        vec![(
            "v1".into(),
            ApplicationState::Void,
            Some(engine::VOID_NOT_STARTED.into())
        )]
    );
    assert_eq!(pending(&mut e, NAME), strings(&["v1"]));
    // Selected afresh, lost again and abandoned: the versions are recorded
    // skipped, not delivered blindly to another run (P05).
    let third = lose(h, &mut e, &worker, &held);
    assert_eq!(given(&third), strings(&["v1"]));
    assert_ne!(delivery(&third).operation, delivery(&lost).operation);
    e.resolve(&resolution(&held, third.fence.epoch, Resolve::Abandon))
        .unwrap();
    let decided = applications(&mut e, NAME);
    assert!(
        decided.contains(&(
            "v1".into(),
            ApplicationState::Skipped,
            Some(engine::SKIP_ABANDONED.into())
        )),
        "{decided:?}"
    );
    assert!(pending(&mut e, NAME).is_empty());
    let next = e.submit(&plan, &request("apply-2")).unwrap();
    assert!(claim(&mut e, &worker, &id(&next, "apply")).is_none());
    assert_eq!(
        row(&mut e, &id(&next, "apply")).failure.as_deref(),
        Some(engine::FAILURE_NOTHING_PENDING)
    );
}
