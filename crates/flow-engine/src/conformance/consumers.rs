//! Consumers on every backend (CAP-02 of
//! `docs/architecture/capture-consumption.md`): a consumer port selects
//! the oldest pending versions of an asset at an invocation's first
//! admission and keeps exactly that selection, with one operation
//! identity, across a retry and a recovery; an accepted success confirms
//! them (all, or a prefix) and carries the `consumed` fact; a terminal
//! failure leaves them pending again; an empty selection skips the
//! invocation; `arrival` admits one invocation at a time; `skip` records a
//! gap and `reprocess` starts a new generation; an `UNCHANGED` slot writes
//! no materialization; an unconsumed version is kept by retention.

use super::*;
use crate::assets::TaskAssets;
use crate::consumers as engine;
use crate::partition::TaskPorts;
use crate::partition::ports::ConsumerPort;
use flow_model::native_lifecycle::{Consumption, PortConsumption};
use flow_store_api::consumers::ApplicationState;
use std::collections::BTreeMap;

pub(super) fn cases<B: Backend>() -> Vec<Case<B>> {
    vec![
        (
            "a_consumer_port_selects_pending_versions_and_confirms_them_on_success",
            selects_and_confirms,
        ),
        (
            "a_consumer_selection_is_pinned_across_retry_and_recovery",
            pinned_selection,
        ),
        (
            "a_terminal_failure_leaves_a_consumer_selection_pending_again",
            failure_repends,
        ),
        (
            "an_arrival_consumer_admits_one_invocation_and_independent_admits_more",
            arrival_order,
        ),
        (
            "a_partial_confirmation_confirms_a_prefix_and_repends_the_rest",
            partial_confirmation,
        ),
        (
            "consumer_skip_records_a_gap_and_reprocess_starts_a_generation",
            skip_and_reprocess,
        ),
        (
            "an_unchanged_slot_writes_no_materialization",
            unchanged_slot,
        ),
        (
            "an_unconsumed_version_is_kept_by_retention",
            unconsumed_retention,
        ),
    ]
}

const ORDERS: &str = "sales:orders";
const SUMMARY: &str = "sales:summary";

/// `loads` materializes the whole `sales:orders` from its return slot.
fn producer() -> PlanSpec {
    let mut plan = plan_of(vec![task("loads")]);
    plan.assets.insert(
        "loads".into(),
        TaskAssets {
            outputs: BTreeMap::from([(ORDERS.into(), "return".into())]),
            checks: BTreeMap::new(),
            partitions: None,
        },
    );
    plan
}

fn port(change: impl FnOnce(&mut ConsumerPort)) -> ConsumerPort {
    let mut port = ConsumerPort {
        parameter: "orders".into(),
        asset: ORDERS.into(),
        consumer: None,
        limit: None,
        versions: Some("all".into()),
        order: None,
        start: None,
        allow_empty: false,
    };
    change(&mut port);
    port
}

/// `apply` consumes `sales:orders` through parameter `orders`.
fn consumer(spec: TaskSpec, port: ConsumerPort) -> PlanSpec {
    let name = spec.task.clone();
    let mut plan = plan_of(vec![spec]);
    plan.partitions.ports.insert(
        name,
        TaskPorts {
            consumes: vec![port],
            ..TaskPorts::default()
        },
    );
    plan
}

/// One more version of `sales:orders`, accepted under `commit`.
fn produce<S: Store>(e: &mut Engine<S>, worker: &str, run: &str, commit: &str) {
    let submitted = e.submit(&producer(), &request(run)).unwrap();
    let loads = id(&submitted, "loads");
    let admission = admit(e, worker, &loads);
    e.complete(&succeed(&admission, commit)).unwrap();
}

/// The commits a consumer port was given, in delivery order.
fn given(admission: &Admission) -> Vec<String> {
    admission
        .asset_inputs
        .iter()
        .filter(|input| input.parameter == "orders")
        .map(|input| input.commit.clone().unwrap())
        .collect()
}

fn delivery(admission: &Admission) -> &engine::Delivery {
    admission
        .consumers
        .iter()
        .find(|delivery| delivery.parameter == "orders")
        .expect("the consumer port is delivered")
}

fn pending<S: Store>(e: &mut Engine<S>, name: &str) -> Vec<String> {
    e.consumer_pending(name, 100)
        .unwrap()
        .into_iter()
        .map(|m| m.commit)
        .collect()
}

fn states<S: Store>(e: &mut Engine<S>, name: &str) -> Vec<(String, ApplicationState)> {
    let (_, applications) = e.consumer(name, 100).unwrap();
    let mut out: Vec<(String, ApplicationState)> = applications
        .into_iter()
        .map(|row| (row.commit, row.state))
        .collect();
    out.sort();
    out
}

fn strings(items: &[&str]) -> Vec<String> {
    items.iter().map(|item| (*item).to_owned()).collect()
}

const NAME: &str = "apply.orders";

/// R32-W05 at the engine: three versions; a limit-2 consumer gets the
/// oldest two, confirms them with its success (the `consumed` fact on its
/// unit), then gets the third; with nothing pending the next run is
/// skipped without running. `latest` reads only the newest version.
fn selects_and_confirms<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    for (at, commit) in ["v1", "v2", "v3"].iter().enumerate() {
        produce(&mut e, &worker, &format!("load-{at}"), commit);
    }
    let plan = consumer(task("apply"), port(|p| p.limit = Some(2)));
    let run = e.submit(&plan, &request("apply-1")).unwrap();
    let apply = id(&run, "apply");
    let admission = admit(&mut e, &worker, &apply);
    assert_eq!(given(&admission), strings(&["v1", "v2"]));
    let first = delivery(&admission).clone();
    assert_eq!((first.consumer.as_str(), first.sequence), (NAME, 1));
    assert_eq!(first.operation.len(), 64);
    assert_eq!(pending(&mut e, NAME), strings(&["v3"]));
    e.complete(&succeed(&admission, "apply-1")).unwrap();
    assert_eq!(
        states(&mut e, NAME),
        vec![
            ("v1".into(), ApplicationState::Confirmed),
            ("v2".into(), ApplicationState::Confirmed),
        ]
    );
    let run = e.submit(&plan, &request("apply-2")).unwrap();
    let admission = admit(&mut e, &worker, &id(&run, "apply"));
    assert_eq!(given(&admission), strings(&["v3"]));
    let second = delivery(&admission).clone();
    assert_eq!(second.sequence, 2);
    assert_ne!(second.operation, first.operation);
    e.complete(&succeed(&admission, "apply-2")).unwrap();
    assert!(pending(&mut e, NAME).is_empty());
    // Nothing pending: skipped at admission, user code never ran.
    let run = e.submit(&plan, &request("apply-3")).unwrap();
    let skipped = id(&run, "apply");
    assert!(claim(&mut e, &worker, &skipped).is_none());
    let settled = row(&mut e, &skipped);
    assert_eq!(settled.state, InvocationState::Skipped);
    assert_eq!(
        settled.failure.as_deref(),
        Some(engine::FAILURE_NOTHING_PENDING)
    );
    let (status, _) = e.consumer(NAME, 10).unwrap();
    assert_eq!((status.counts.pending, status.counts.confirmed), (0, 3));
    // `latest` (the default) reads only the newest version of the asset.
    let plan = consumer(
        task("latest"),
        port(|p| {
            p.versions = None;
        }),
    );
    let run = e.submit(&plan, &request("latest-1")).unwrap();
    let admission = admit(&mut e, &worker, &id(&run, "latest"));
    assert_eq!(given(&admission), strings(&["v3"]));
    e.complete(&succeed(&admission, "latest-1")).unwrap();
    produce(&mut e, &worker, "load-4", "v4");
    assert_eq!(pending(&mut e, "latest.orders"), strings(&["v4"]));
    // Another consumer of the same asset starts at the beginning.
    assert_eq!(pending(&mut e, NAME), strings(&["v4"]));
}

/// R32-W07 at the engine: a failed attempt's retry and a recovered lost
/// attempt receive exactly the versions and operation identity of the
/// first dispatch, even though a newer version arrived in between.
fn pinned_selection<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    produce(&mut e, &worker, "load-1", "v1");
    let mut spec = task("apply");
    spec.retry = Some(RetryPolicy::fixed(2, 1_000));
    spec.loss_policy = LossPolicy::RetrySafe;
    let plan = consumer(spec, port(|_| {}));
    let run = e.submit(&plan, &request("apply")).unwrap();
    let apply = id(&run, "apply");
    let first = admit(&mut e, &worker, &apply);
    let pinned = delivery(&first).clone();
    produce(&mut e, &worker, "load-2", "v2");
    e.complete(&fail(&first, "apply-1", "error")).unwrap();
    assert_eq!(state(&mut e, &apply), InvocationState::RetryWait);
    assert_eq!(
        states(&mut e, NAME),
        vec![("v1".into(), ApplicationState::Admitted)]
    );
    drop(e);
    h.controls.advance(2_000);
    let mut e = h.engine();
    let second = admit(&mut e, &worker, &apply);
    assert_eq!(given(&second), strings(&["v1"]));
    assert_eq!(delivery(&second), &pinned);
    // The lease ends: a retry-safe recovery keeps the selection too.
    drop(e);
    h.controls.advance(LEASE as i64 + 1_000);
    let mut e = h.engine();
    assert_eq!(e.recover_expired(&apply).unwrap(), Recovery::Ready);
    let third = admit(&mut e, &worker, &apply);
    assert_eq!(delivery(&third), &pinned);
    e.complete(&succeed(&third, "apply-3")).unwrap();
    assert_eq!(
        states(&mut e, NAME),
        vec![("v1".into(), ApplicationState::Confirmed)]
    );
    assert_eq!(pending(&mut e, NAME), strings(&["v2"]));
}

/// R32-W09 at the engine: a failure without a retry voids the selection,
/// so the next invocation is given the same versions under a new
/// operation identity.
fn failure_repends<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    produce(&mut e, &worker, "load-1", "v1");
    produce(&mut e, &worker, "load-2", "v2");
    let plan = consumer(task("apply"), port(|_| {}));
    let run = e.submit(&plan, &request("apply-1")).unwrap();
    let first = admit(&mut e, &worker, &id(&run, "apply"));
    let before = delivery(&first).clone();
    e.complete(&fail(&first, "apply-1", "error")).unwrap();
    assert_eq!(state(&mut e, &id(&run, "apply")), InvocationState::Failed);
    assert_eq!(pending(&mut e, NAME), strings(&["v1", "v2"]));
    let run = e.submit(&plan, &request("apply-2")).unwrap();
    let second = admit(&mut e, &worker, &id(&run, "apply"));
    assert_eq!(given(&second), strings(&["v1", "v2"]));
    assert_ne!(delivery(&second).operation, before.operation);
    // Cancelling a dispatched invocation holds it for recovery: its
    // selection stays admitted to it, never given to another.
    assert_eq!(e.cancel(&id(&run, "apply")).unwrap(), C::HeldForRecovery);
    assert!(pending(&mut e, NAME).is_empty());
    // Cancelling one never dispatched gives nothing back: it held none.
    let run = e.submit(&plan, &request("apply-3")).unwrap();
    assert_eq!(
        e.cancel(&id(&run, "apply")).unwrap(),
        C::CancelledBeforeDispatch
    );
    assert!(pending(&mut e, NAME).is_empty());
}

/// R32-W11 at the engine: under `arrival` a second invocation waits while
/// the first holds admitted versions; under `independent` it is given the
/// versions the first does not hold.
fn arrival_order<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    for (at, commit) in ["v1", "v2", "v3"].iter().enumerate() {
        produce(&mut e, &worker, &format!("load-{at}"), commit);
    }
    let plan = consumer(task("apply"), port(|p| p.limit = Some(1)));
    let one = e.submit(&plan, &request("apply-1")).unwrap();
    let two = e.submit(&plan, &request("apply-2")).unwrap();
    let first = admit(&mut e, &worker, &id(&one, "apply"));
    assert_eq!(given(&first), strings(&["v1"]));
    assert!(claim(&mut e, &worker, &id(&two, "apply")).is_none());
    assert!(matches!(
        verdict(&mut e, &id(&two, "apply"), &worker),
        Verdict::Wait(Wait::ConsumerHeld { .. })
    ));
    e.complete(&succeed(&first, "apply-1")).unwrap();
    let second = admit(&mut e, &worker, &id(&two, "apply"));
    assert_eq!(given(&second), strings(&["v2"]));
    e.complete(&succeed(&second, "apply-2")).unwrap();

    let plan = consumer(
        task("parallel"),
        port(|p| {
            p.limit = Some(1);
            p.order = Some("independent".into());
        }),
    );
    let one = e.submit(&plan, &request("parallel-1")).unwrap();
    let two = e.submit(&plan, &request("parallel-2")).unwrap();
    let first = admit(&mut e, &worker, &id(&one, "parallel"));
    let second = admit(&mut e, &worker, &id(&two, "parallel"));
    assert_eq!(given(&first), strings(&["v1"]));
    assert_eq!(given(&second), strings(&["v2"]));
}

/// R32-W12 at the engine: a body that confirms one of two versions
/// confirms that one (with its receipt) and leaves the other pending.
fn partial_confirmation<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    produce(&mut e, &worker, "load-1", "v1");
    produce(&mut e, &worker, "load-2", "v2");
    let plan = consumer(task("apply"), port(|_| {}));
    let run = e.submit(&plan, &request("apply")).unwrap();
    let admission = admit(&mut e, &worker, &id(&run, "apply"));
    let mut envelope = succeed(&admission, "apply-1");
    envelope.consumption = Some(Consumption {
        ports: vec![PortConsumption {
            parameter: "orders".into(),
            count: Some(1),
            changed_rows: Some(7),
            receipt: Some("txn-42".into()),
        }],
        unchanged: Vec::new(),
    });
    e.complete(&envelope).unwrap();
    // The replay of the same completion is the same receipt.
    assert!(e.complete(&envelope).is_ok());
    let (_, applications) = e.consumer(NAME, 10).unwrap();
    let confirmed: Vec<_> = applications
        .iter()
        .filter(|row| row.state == ApplicationState::Confirmed)
        .map(|row| {
            (
                row.commit.as_str(),
                row.changed_rows,
                row.receipt.as_deref(),
            )
        })
        .collect();
    assert_eq!(confirmed, vec![("v1", Some(7), Some("txn-42"))]);
    assert_eq!(pending(&mut e, NAME), strings(&["v2"]));
}

/// R32-W26 at the engine: `skip` records the oldest pending versions
/// `skipped` (the gap) and they are no longer pending; `reprocess` starts
/// the next generation, in which every version is pending again; both are
/// refused for an unknown consumer and reprocess while versions are
/// admitted.
fn skip_and_reprocess<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    for (at, commit) in ["v1", "v2", "v3"].iter().enumerate() {
        produce(&mut e, &worker, &format!("load-{at}"), commit);
    }
    let plan = consumer(task("apply"), port(|_| {}));
    let run = e.submit(&plan, &request("apply-1")).unwrap();
    let admission = admit(&mut e, &worker, &id(&run, "apply"));
    assert!(matches!(
        e.reprocess_consumer(NAME),
        Err(Error::Invalid(found)) if found[0].code == engine::CONSUMER_BUSY
    ));
    e.complete(&succeed(&admission, "apply-1")).unwrap();
    produce(&mut e, &worker, "load-4", "v4");
    produce(&mut e, &worker, "load-5", "v5");
    let skipped = e.skip_consumer(NAME, 1).unwrap();
    assert_eq!(skipped.versions.len(), 1);
    assert_eq!(skipped.versions[0].commit, "v4");
    assert_eq!(skipped.pending, 1);
    assert_eq!(pending(&mut e, NAME), strings(&["v5"]));
    let next = e.reprocess_consumer(NAME).unwrap();
    assert_eq!(next.generation, 2);
    assert_eq!(
        pending(&mut e, NAME),
        strings(&["v1", "v2", "v3", "v4", "v5"])
    );
    for missing in [
        e.reprocess_consumer("absent.orders").map(|_| ()),
        e.skip_consumer("absent.orders", 1).map(|_| ()),
    ] {
        assert!(matches!(
            missing,
            Err(Error::Invalid(found)) if found[0].code == engine::CONSUMER_NOT_FOUND
        ));
    }
    let listed = e.consumers(None, 10).unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].row.name, NAME);
    assert_eq!(listed[0].counts.pending, 5);
}

/// An `UNCHANGED` plain slot of a consumer task's asset output is
/// accepted with no value and writes no materialization.
fn unchanged_slot<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    produce(&mut e, &worker, "load-1", "v1");
    let mut plan = consumer(task("apply"), port(|_| {}));
    plan.assets.insert(
        "apply".into(),
        TaskAssets {
            outputs: BTreeMap::from([(SUMMARY.into(), "return".into())]),
            checks: BTreeMap::new(),
            partitions: None,
        },
    );
    let run = e.submit(&plan, &request("apply")).unwrap();
    let admission = admit(&mut e, &worker, &id(&run, "apply"));
    let mut envelope = succeed(&admission, "apply-1");
    envelope.outputs.clear();
    envelope.consumption = Some(Consumption {
        ports: Vec::new(),
        unchanged: vec!["return".into()],
    });
    e.complete(&envelope).unwrap();
    assert_eq!(
        state(&mut e, &id(&run, "apply")),
        InvocationState::Succeeded
    );
    let (records, _) = e.asset_records("apply-1").unwrap();
    assert!(records.iter().all(|m| m.asset != SUMMARY), "{records:?}");
    assert_eq!(
        states(&mut e, NAME),
        vec![("v1".into(), ApplicationState::Confirmed)]
    );
}

/// A version a consumer has not consumed keeps its run (`unconsumed`)
/// whatever the policy says; once consumed it no longer does.
fn unconsumed_retention<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    // The consumer exists before the version, as a project apply makes it.
    let plan = consumer(
        task("apply"),
        port(|p| {
            p.allow_empty = true;
        }),
    );
    let run = e.submit(&plan, &request("apply-0")).unwrap();
    let admission = admit(&mut e, &worker, &id(&run, "apply"));
    assert!(given(&admission).is_empty());
    e.complete(&succeed(&admission, "apply-0")).unwrap();
    produce(&mut e, &worker, "load-1", "v1");
    let kept = |e: &mut E<B>| {
        e.explain_retention(Some("load-1"), None, 1)
            .unwrap()
            .map(|report| report.runs[0].json().to_string())
            .unwrap_or_default()
    };
    assert!(kept(&mut e).contains("unconsumed"), "{}", kept(&mut e));
    let run = e.submit(&plan, &request("apply-1")).unwrap();
    let admission = admit(&mut e, &worker, &id(&run, "apply"));
    e.complete(&succeed(&admission, "apply-1")).unwrap();
    assert!(!kept(&mut e).contains("unconsumed"), "{}", kept(&mut e));
}
