//! Asset input admission on every backend (R32-M4-01, PT-04a): guard 8
//! resolves each input slice of a partitioned task at its first admission
//! and pins it in `asset_input`; every later admission reads the pins, so
//! inputs never move (S07 at the engine). A required slice with no record
//! fails, waits or is admitted absent by the port's `missing` policy. An
//! `asset` edge orders a consumer behind an in-run producer without
//! counting in its trigger rule. A pending consumer keeps only the values
//! it pinned.

use super::automation::{read, write};
use super::*;
use crate::assets::TaskAssets;
use crate::decide::{AssetInput, FAILURE_INPUT_MISSING, Wait};
use crate::link::{Action, Rerun};
use crate::partition::{AssetPartitionSpec, DomainSpec, ExtentSpec, InputPort, Missing, TaskPorts};
use flow_store_api::partitions::*;
use serde_json::json;
use std::collections::BTreeMap;

pub(super) fn cases<B: Backend>() -> Vec<Case<B>> {
    vec![
        (
            "asset_inputs_pin_at_the_first_admission_and_never_move",
            pinned_inputs,
        ),
        (
            "a_missing_input_slice_fails_waits_or_is_admitted_absent",
            missing_policies,
        ),
        (
            "an_asset_edge_orders_without_counting_in_the_trigger_rule",
            asset_edges,
        ),
        (
            "a_linked_run_with_a_changed_slice_digest_resolves_its_inputs_afresh",
            linked_digest,
        ),
        (
            "a_pending_consumer_keeps_only_the_values_it_pinned",
            consumed_values,
        ),
    ]
}

const ORDERS: &str = "sales:orders";
const REGIONS: &str = "regions";

pub(super) fn selecting(run: &str, keys: &[&str]) -> RunRequest {
    let context =
        plan::context_document(&json!({ "partitions": { REGIONS: { "keys": keys } } })).unwrap();
    RunRequest::with_context(Some(run.into()), context)
}

fn port(missing: Missing) -> TaskPorts {
    TaskPorts {
        inputs: vec![InputPort {
            parameter: "orders".into(),
            asset: ORDERS.into(),
            mapping: None,
            missing,
            from: None,
        }],
        outputs: BTreeMap::new(),
        consumes: Vec::new(),
    }
}

/// `report` reads `sales:orders` (static domain `regions`: eu, fr, us) through
/// input `orders` under `missing`; nothing in the plan writes it.
pub(super) fn consumer(missing: Missing) -> PlanSpec {
    let mut plan = plan_of(vec![task("report")]);
    plan.partitions.domains.insert(
        REGIONS.into(),
        DomainSpec::Static {
            keys: vec!["eu".into(), "fr".into(), "us".into()],
        },
    );
    plan.partitions.assets.insert(
        ORDERS.into(),
        AssetPartitionSpec {
            domain: REGIONS.into(),
            extent: ExtentSpec::default(),
        },
    );
    plan.partitions.ports.insert("report".into(), port(missing));
    plan
}

/// `consumer` with `loads`, which materializes `sales:orders` (slot
/// `asset.0`) and declares no edge to `report`.
fn produced(missing: Missing) -> PlanSpec {
    let mut plan = consumer(missing);
    let mut loads = task("loads");
    loads.outputs = vec![SlotContract {
        slot: "asset.0".into(),
        codec_contract: codec(),
        required: true,
        keyed: false,
    }];
    plan.tasks.insert(0, loads);
    plan.assets.insert(
        "loads".into(),
        TaskAssets {
            outputs: BTreeMap::from([(ORDERS.into(), "asset.0".into())]),
            ..TaskAssets::default()
        },
    );
    plan
}

/// Run `name` of a one-task plan and return its accepted commit (`name`),
/// whose `return` value a slice record names.
pub(super) fn source<S: Store>(e: &mut Engine<S>, worker: &str, name: &str) -> String {
    let run = e
        .submit(&plan_of(vec![task("source")]), &request(name))
        .unwrap();
    let admission = admit(e, worker, &id(&run, "source"));
    e.complete(&succeed(&admission, name)).unwrap();
    name.to_owned()
}

/// The record of `key` the commit `source` wrote, accepted at `at_ms`.
fn value<S: Store>(e: &mut Engine<S>, commit: &str, key: &str, at_ms: i64) -> Mutation {
    record(e, ORDERS, commit, key, at_ms)
}

/// The record of `asset`'s slice `key` naming the `return` value of the
/// commit `source` accepted, at `at_ms`.
pub(super) fn record<S: Store>(
    e: &mut Engine<S>,
    asset: &str,
    commit: &str,
    key: &str,
    at_ms: i64,
) -> Mutation {
    let output = e.outputs(commit).unwrap().remove(0);
    Mutation::InsertMaterialization(MaterializationRow {
        commit: commit.into(),
        asset: asset.into(),
        partition: Some(key.into()),
        run: commit.into(),
        task: "source".into(),
        epoch: 1,
        attempt: format!("{commit}-attempt"),
        slot: "return".into(),
        size: output.size,
        digest: output.digest,
        accepted_at_ms: at_ms,
        coverage: Coverage::Value,
        order_key: 0,
    })
}

fn empty(commit: &str, key: &str, at_ms: i64) -> Mutation {
    Mutation::InsertMaterialization(MaterializationRow {
        commit: commit.into(),
        asset: ORDERS.into(),
        partition: Some(key.into()),
        run: commit.into(),
        task: "source".into(),
        epoch: 1,
        attempt: format!("{commit}-attempt"),
        slot: String::new(),
        size: 0,
        digest: blob_digest(b""),
        accepted_at_ms: at_ms,
        coverage: Coverage::Empty,
        order_key: 0,
    })
}

/// `(key, state, commit)` of each pinned slice.
pub(super) fn slices(inputs: &[AssetInput]) -> Vec<(&str, AssetInputState, Option<&str>)> {
    inputs
        .iter()
        .map(|input| (input.key.as_str(), input.state, input.commit.as_deref()))
        .collect()
}

fn stored<S: Store>(store: &mut S, id: &InvocationId) -> Vec<(String, AssetInputState, i64)> {
    read(store, |tx| tx.load_asset_inputs(&id.run, Some(&id.task)))
        .into_iter()
        .map(|row| (row.partition_key, row.state, row.epoch))
        .collect()
}

/// S07 at the engine: the first admission pins a value slice (`bound`) and
/// an empty one (`empty`, delivered absent); a newer record accepted
/// before the retry moves nothing: the retry, its explanation and the
/// stored rows still name the first record, at the first epoch.
fn pinned_inputs<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    let mut store = h.connect();
    let first = source(&mut e, &worker, "first");
    let newer = source(&mut e, &worker, "newer");
    let record = value(&mut e, &first, "eu", 10);
    write(&mut store, vec![record, empty("blank", "us", 10)]).unwrap();

    let mut plan = consumer(Missing::Fail);
    plan.tasks[0].retry = Some(RetryPolicy::fixed(1, 1_000));
    let run = e
        .submit(&plan, &selecting("pinned", &["eu", "us"]))
        .unwrap();
    let report = id(&run, "report");
    let admission = admit(&mut e, &worker, &report);
    let expected = vec![
        ("eu", AssetInputState::Bound, Some("first")),
        ("us", AssetInputState::Empty, Some("blank")),
    ];
    assert_eq!(slices(&admission.asset_inputs), expected);
    let bound = &admission.asset_inputs[0];
    assert_eq!(
        (
            bound.parameter.as_str(),
            bound.asset.as_str(),
            bound.slot.as_deref()
        ),
        ("orders", ORDERS, Some("return"))
    );
    assert_eq!(bound.source_run.as_deref(), Some("first"));
    assert_eq!(admission.asset_inputs[1].slot, None);
    let pins = vec![
        ("eu".to_owned(), AssetInputState::Bound, 1),
        ("us".to_owned(), AssetInputState::Empty, 1),
    ];
    assert_eq!(stored(&mut store, &report), pins);

    // A newer record of eu, then a retryable failure.
    let record = value(&mut e, &newer, "eu", 20);
    write(&mut store, vec![record]).unwrap();
    e.complete(&fail(&admission, "attempt-1", "transient"))
        .unwrap();
    h.controls.advance(1_000 + SLACK);
    let explained = e.explain(&report, &worker).unwrap().unwrap();
    assert!(explained.asset_inputs_pinned);
    assert_eq!(slices(&explained.asset_inputs), expected);
    let retry = admit(&mut e, &worker, &report);
    assert!(retry.fence.epoch > admission.fence.epoch);
    assert_eq!(retry.asset_inputs, admission.asset_inputs);
    assert_eq!(stored(&mut store, &report), pins);

    // A fresh run of the same selection pins the newest record.
    let fresh = e.submit(&plan, &selecting("fresh", &["eu"])).unwrap();
    let admission = admit(&mut e, &worker, &id(&fresh, "report"));
    assert_eq!(
        slices(&admission.asset_inputs),
        [("eu", AssetInputState::Bound, Some("newer"))]
    );
}

/// The required-but-missing clause: with no record of `us`, `fail` (the
/// default) settles the invocation `failed` (`input_missing`) without
/// running user code or pinning anything; `wait` keeps it `ready` until a
/// record exists and then pins it; `allow` admits it with the slice
/// `missing`. The explanation names the missing slice first.
fn missing_policies<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    let mut store = h.connect();
    let first = source(&mut e, &worker, "first");
    let record = value(&mut e, &first, "eu", 10);
    write(&mut store, vec![record]).unwrap();
    let both = ["eu", "us"];

    // fail
    let run = e
        .submit(&consumer(Missing::Fail), &selecting("failing", &both))
        .unwrap();
    let report = id(&run, "report");
    let explained = e.explain(&report, &worker).unwrap().unwrap();
    assert!(!explained.asset_inputs_pinned);
    assert_eq!(
        slices(&explained.asset_inputs),
        [
            ("eu", AssetInputState::Bound, Some("first")),
            ("us", AssetInputState::Missing, None),
        ]
    );
    assert!(matches!(
        explained.verdict(),
        Verdict::Settle(decide::Settlement::InputMissing)
    ));
    assert!(claim(&mut e, &worker, &report).is_none());
    let failed = row(&mut e, &report);
    assert_eq!(failed.state, InvocationState::Failed);
    assert_eq!(failed.failure.as_deref(), Some(FAILURE_INPUT_MISSING));
    assert_eq!(failed.epoch, 0);
    assert!(stored(&mut store, &report).is_empty());

    // wait
    let run = e
        .submit(&consumer(Missing::Wait), &selecting("waiting", &both))
        .unwrap();
    let report = id(&run, "report");
    assert!(claim(&mut e, &worker, &report).is_none());
    assert_eq!(state(&mut e, &report), InvocationState::Ready);
    // Parked like a gate wait: guard 8 still names what it waits for.
    let explained = e.explain(&report, &worker).unwrap().unwrap();
    let waiting = explained
        .guards
        .iter()
        .map(|(_, verdict)| verdict)
        .find(|verdict| matches!(verdict, Verdict::Wait(Wait::InputMissing { .. })));
    match waiting.cloned().unwrap_or(Verdict::Admit) {
        Verdict::Wait(Wait::InputMissing {
            parameter,
            asset,
            keys,
            count,
        }) => {
            assert_eq!((parameter.as_str(), asset.as_str()), ("orders", ORDERS));
            assert_eq!((keys, count), (vec!["us".to_owned()], 1));
        }
        other => panic!("expected a missing-input wait, got {other:?}"),
    }
    assert!(stored(&mut store, &report).is_empty());
    let later = source(&mut e, &worker, "later");
    let record = value(&mut e, &later, "us", 20);
    write(&mut store, vec![record]).unwrap();
    h.controls
        .advance(i64::from(Limits::default().gate_recheck_ms) + SLACK);
    let admission = admit(&mut e, &worker, &report);
    assert_eq!(
        slices(&admission.asset_inputs),
        [
            ("eu", AssetInputState::Bound, Some("first")),
            ("us", AssetInputState::Bound, Some("later")),
        ]
    );

    // allow: `fr` never had a record.
    let run = e
        .submit(
            &consumer(Missing::Allow),
            &selecting("absent", &["eu", "fr"]),
        )
        .unwrap();
    let report = id(&run, "report");
    let admission = admit(&mut e, &worker, &report);
    assert_eq!(
        slices(&admission.asset_inputs),
        [
            ("eu", AssetInputState::Bound, Some("first")),
            ("fr", AssetInputState::Missing, None),
        ]
    );
    assert_eq!(
        stored(&mut store, &report),
        [
            ("eu".to_owned(), AssetInputState::Bound, 1),
            ("fr".to_owned(), AssetInputState::Missing, 1),
        ]
    );
}

/// `report` reads the asset `loads` writes and declares no edge from it:
/// it gets an `asset` edge, waits while `loads` is unfinished, and is
/// ready (not `upstream_failed`) once `loads` failed. A declared edge back
/// from `report` to `loads` makes a cycle.
fn asset_edges<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    let plan = produced(Missing::Allow);
    let run = e.submit(&plan, &selecting("ordered", &["eu"])).unwrap();
    let report = id(&run, "report");
    let loads = id(&run, "loads");
    let explained = e.explain(&report, &worker).unwrap().unwrap();
    assert_eq!(explained.invocation.state, InvocationState::Waiting);
    assert_eq!(
        explained.predecessors,
        [("loads".to_owned(), InvocationState::Ready)]
    );
    assert!(claim(&mut e, &worker, &report).is_none());
    let admission = admit(&mut e, &worker, &loads);
    e.complete(&fail(&admission, "loads-1", "permanent"))
        .unwrap();
    drain(&mut e);
    assert_eq!(state(&mut e, &loads), InvocationState::Failed);
    assert_eq!(state(&mut e, &report), InvocationState::Ready);
    let admission = admit(&mut e, &worker, &report);
    assert_eq!(
        slices(&admission.asset_inputs),
        [("eu", AssetInputState::Missing, None)]
    );

    let mut cyclic = produced(Missing::Allow);
    let loads = cyclic
        .tasks
        .iter_mut()
        .find(|task| task.task == "loads")
        .unwrap();
    loads.after = vec![EdgeSpec::control("report")];
    match e.submit(&cyclic, &selecting("cyclic", &["eu"])) {
        Err(Error::Invalid(found)) => {
            assert!(
                found.iter().any(|d| d.code == "DEPENDENCY_CYCLE"),
                "{found:?}"
            );
        }
        other => panic!("expected DEPENDENCY_CYCLE, got {other:?}"),
    }
}

/// A linked run whose `report` selects more slices than its parent's (its
/// slice digest differs) re-executes it, and that invocation resolves its
/// inputs afresh at its own first admission: the newest record, not the
/// parent's pins.
fn linked_digest<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    let mut store = h.connect();
    let first = source(&mut e, &worker, "first");
    let record = value(&mut e, &first, "eu", 10);
    write(&mut store, vec![record]).unwrap();
    let plan = consumer(Missing::Allow);
    let parent = e.submit(&plan, &selecting("parent", &["eu"])).unwrap();
    let admission = admit(&mut e, &worker, &id(&parent, "report"));
    assert_eq!(
        slices(&admission.asset_inputs),
        [("eu", AssetInputState::Bound, Some("first"))]
    );
    e.complete(&succeed(&admission, "parent-report")).unwrap();
    drain(&mut e);

    let newer = source(&mut e, &worker, "newer");
    let record = value(&mut e, &newer, "eu", 20);
    write(&mut store, vec![record]).unwrap();
    let rerun = Rerun {
        parent: "parent".into(),
        seeds: vec!["report".into()],
        downstream: false,
        upstream: false,
        partitions: None,
    };
    let (child, decision) = e
        .rerun(&plan, &selecting("child", &["eu", "us"]), &rerun)
        .unwrap();
    assert_eq!(decision.task("report").unwrap().action, Action::Run);
    let admission = admit(&mut e, &worker, &id(&child, "report"));
    assert_eq!(
        slices(&admission.asset_inputs),
        [
            ("eu", AssetInputState::Bound, Some("newer")),
            ("us", AssetInputState::Missing, None),
        ]
    );
    // The parent's pins are its own.
    assert_eq!(
        stored(&mut store, &id(&parent, "report")),
        [("eu".to_owned(), AssetInputState::Bound, 1)]
    );
}

/// Value retention keeps a superseded record's value while an unfinished
/// run pinned it (`pending_consumer`), and only that value: the producer
/// run's other values expire, and so does the pinned one once its
/// consumer finished.
fn consumed_values<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    e.set_maintenance(MaintenanceSettings {
        batch: 256,
        ..MaintenanceSettings::default()
    })
    .unwrap();
    let worker = e.register_worker("worker", "host").unwrap();
    let mut store = h.connect();
    let first = source(&mut e, &worker, "first");
    let other = source(&mut e, &worker, "other");
    let record = value(&mut e, &first, "eu", 10);
    write(&mut store, vec![record]).unwrap();
    // `tail` after `report` keeps the run unfinished once `report` is done.
    let mut plan = consumer(Missing::Fail);
    plan.tasks
        .push(after("tail", TriggerRule::AllSuccess, &["report"]));
    let run = e.submit(&plan, &selecting("consumer", &["eu"])).unwrap();
    let admission = admit(&mut e, &worker, &id(&run, "report"));
    e.complete(&succeed(&admission, "consumer-report")).unwrap();
    drain(&mut e);
    // A newer record supersedes the pinned one: the asset rule no longer
    // keeps `first`.
    let newer = source(&mut e, &worker, "newer");
    let record = value(&mut e, &newer, "eu", 20);
    write(&mut store, vec![record]).unwrap();

    super::values::apply(
        &mut e,
        vec![("values", vec![super::values::rule("keep-for", json!("1d"))])],
    );
    h.controls.advance(2 * 86_400_000);
    let kind = MaintenanceKind::RetentionValues;
    let items = super::values::run_job(&mut e, &h.controls, &worker, kind);
    assert!(items.contains(&"other:return".to_owned()), "{items:?}");
    assert!(!items.contains(&"first:return".to_owned()), "{items:?}");
    assert_eq!(e.outputs(&first).unwrap()[0].expired_at_ms, None);
    assert!(e.outputs(&other).unwrap()[0].expired_at_ms.is_some());

    // The consumer finishes: nothing pins `first` any more.
    let tail = admit(&mut e, &worker, &id(&run, "tail"));
    e.complete(&succeed(&tail, "consumer-tail")).unwrap();
    drain(&mut e);
    let items = super::values::run_job(&mut e, &h.controls, &worker, kind);
    assert!(items.contains(&"first:return".to_owned()), "{items:?}");
    assert!(e.outputs(&first).unwrap()[0].expired_at_ms.is_some());
}
