//! Partition status, slice reruns and fresh-run selection on every backend
//! (R32-M4-01, PT-07): `partition_status` reads missing, empty, current,
//! stale, in-progress and unknown per slice from rows alone; a rerun
//! narrowed to one slice re-executes the tasks of that slice and binds the
//! rest, and a slice it leaves out keeps its parent's record; a fresh run
//! selecting a task or an asset runs it and what it needs and skips the
//! rest; a consumer's slice is stale after its upstream slice is rerun.

use super::*;
use crate::assets::TaskAssets;
use crate::link::{Action, RERUN_PARTITION_OUTSIDE_PARENT, Reason, Rerun};
use crate::partition::status::{Span, Status, StatusQuery};
use crate::partition::{AssetPartitionSpec, DomainSpec, ExtentSpec, InputPort, Missing, TaskPorts};
use crate::partition_domains::ASSET_NOT_PARTITIONED;
use serde_json::json;
use std::collections::BTreeMap;

pub(super) fn cases<B: Backend>() -> Vec<Case<B>> {
    vec![
        (
            "status_reads_missing_empty_current_in_progress_and_stale_after_an_upstream_rerun",
            statuses,
        ),
        (
            "a_rerun_of_one_slice_re_executes_it_and_binds_the_rest",
            slice_rerun,
        ),
        (
            "a_fresh_run_selecting_a_task_or_asset_runs_what_it_needs_and_skips_the_rest",
            fresh_selection,
        ),
    ]
}

const ORDERS: &str = "sales:orders";
const REPORT: &str = "sales:report";
const REGIONS: &str = "regions";

fn keyed(slot: &str) -> SlotContract {
    SlotContract {
        slot: slot.into(),
        codec_contract: codec(),
        required: true,
        keyed: false,
    }
}

/// `loads` writes `sales:orders` per region; `report` reads it (input
/// `orders`) and writes `sales:report` per region; `notes` touches no
/// partition. The domain `regions` is eu, fr, us.
fn plan() -> PlanSpec {
    let mut loads = task("loads");
    loads.outputs = vec![keyed("asset.0")];
    let mut report = task("report");
    report.outputs = vec![keyed("asset.0")];
    let mut plan = plan_of(vec![loads, report, task("notes")]);
    for (task, asset) in [("loads", ORDERS), ("report", REPORT)] {
        plan.assets.insert(
            task.into(),
            TaskAssets {
                outputs: BTreeMap::from([(asset.into(), "asset.0".into())]),
                ..TaskAssets::default()
            },
        );
        plan.partitions.assets.insert(
            asset.into(),
            AssetPartitionSpec {
                domain: REGIONS.into(),
                extent: ExtentSpec::default(),
            },
        );
    }
    plan.partitions.domains.insert(
        REGIONS.into(),
        DomainSpec::Static {
            keys: vec!["eu".into(), "fr".into(), "us".into()],
        },
    );
    plan.partitions.ports.insert(
        "report".into(),
        TaskPorts {
            inputs: vec![InputPort {
                parameter: "orders".into(),
                asset: ORDERS.into(),
                mapping: None,
                missing: Missing::Fail,
                from: None,
            }],
            outputs: BTreeMap::new(),
            consumes: Vec::new(),
        },
    );
    plan
}

fn context(document: serde_json::Value) -> String {
    plan::context_document(&document).unwrap()
}

fn selecting(run: &str, keys: &[&str]) -> RunRequest {
    RunRequest::with_context(
        Some(run.into()),
        context(json!({ "partitions": { REGIONS: { "keys": keys } } })),
    )
}

/// Complete the admitted `task` with a value of `asset.0` per key in
/// `values` and accepted empty slices for `empty`.
fn complete<S: Store>(
    e: &mut Engine<S>,
    admission: &Admission,
    commit: &str,
    values: &[&str],
    empty: &[&str],
) {
    let mut envelope = succeed(admission, commit);
    envelope.outputs = values
        .iter()
        .map(|key| Output::inline(&format!("asset.0@{key}"), &codec(), *b"[1]"))
        .collect();
    envelope.empty = empty.iter().map(|key| format!("asset.0@{key}")).collect();
    e.complete(&envelope).unwrap();
    drain(e);
}

fn status<S: Store>(e: &mut Engine<S>, asset: &str) -> Vec<(String, Status, Status)> {
    query(e, asset, Span::All, None)
        .into_iter()
        .map(|slice| (slice.key, slice.status, slice.standing))
        .collect()
}

fn query<S: Store>(
    e: &mut Engine<S>,
    asset: &str,
    span: Span,
    only: Option<Status>,
) -> Vec<crate::partition::status::SliceStatus> {
    e.partition_status(&StatusQuery {
        asset,
        span,
        only,
        after: None,
        limit: 16,
    })
    .unwrap()
    .slices
}

fn at(key: &str, status: Status, standing: Status) -> (String, Status, Status) {
    (key.into(), status, standing)
}

fn record_run<S: Store>(e: &mut Engine<S>, asset: &str, key: &str) -> String {
    query(e, asset, Span::Keys(vec![key.into()]), None)[0]
        .record
        .as_ref()
        .unwrap()
        .run
        .clone()
}

/// R32-D status at the engine: before any work every slice is missing and
/// the selected ones are in progress; after the run `report` is current at
/// eu and empty at fr, us missing. A fresh run of `loads` alone at eu (its
/// upstream rerun) leaves `report@eu` stale, naming the changed input, and
/// `report@fr` empty; a run of `report` alone at eu makes it current again.
fn statuses<B: Backend>(h: &mut Harness<B>) {
    use Status::*;
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    let plan = plan();
    let run = e.submit(&plan, &selecting("first", &["eu", "fr"])).unwrap();
    assert_eq!(
        status(&mut e, REPORT),
        [
            at("eu", InProgress, Missing),
            at("fr", InProgress, Missing),
            at("us", Missing, Missing),
        ]
    );
    // `only` matches the status: a slice in progress is not missing.
    let missing = query(&mut e, REPORT, Span::All, Some(Missing));
    assert_eq!(missing.len(), 1);
    assert_eq!(missing[0].key, "us");
    let working = query(&mut e, REPORT, Span::Keys(vec!["eu".into()]), None);
    assert_eq!(working[0].producers.len(), 1);
    assert_eq!(working[0].producers[0].task, "report");

    let loads = admit(&mut e, &worker, &id(&run, "loads"));
    // A running invocation's reservation counts too.
    assert!(
        query(&mut e, ORDERS, Span::Keys(vec!["eu".into()]), None)[0]
            .producers
            .iter()
            .any(|producer| producer.reserved)
    );
    complete(&mut e, &loads, "first-loads", &["eu", "fr"], &[]);
    let report = admit(&mut e, &worker, &id(&run, "report"));
    complete(&mut e, &report, "first-report", &["eu"], &["fr"]);
    assert_eq!(
        status(&mut e, REPORT),
        [
            at("eu", Current, Current),
            at("fr", Empty, Empty),
            at("us", Missing, Missing),
        ]
    );

    // The upstream slice eu is rerun by a fresh run of `loads` alone.
    let again = RunRequest::with_context(
        Some("again".into()),
        context(json!({
            "partitions": { REGIONS: { "keys": ["eu"] } },
            "select": { "tasks": ["loads"] },
        })),
    );
    let rerun = e.submit(&plan, &again).unwrap();
    assert_eq!(
        state(&mut e, &id(&rerun, "report")),
        InvocationState::Skipped
    );
    // A later acceptance is the newer record.
    h.controls.advance(1_000);
    let loads = admit(&mut e, &worker, &id(&rerun, "loads"));
    complete(&mut e, &loads, "again-loads", &["eu"], &[]);
    assert_eq!(
        status(&mut e, REPORT),
        [
            at("eu", Stale, Stale),
            at("fr", Empty, Empty),
            at("us", Missing, Missing),
        ]
    );
    let stale = query(&mut e, REPORT, Span::All, Some(Stale));
    assert_eq!(stale.len(), 1);
    let changed = &stale[0].changed;
    assert_eq!(changed.len(), 1);
    assert_eq!(
        (
            changed[0].parameter.as_str(),
            changed[0].asset.as_str(),
            changed[0].key.as_str(),
            changed[0].pinned.as_deref(),
            changed[0].current.as_deref(),
        ),
        (
            "orders",
            ORDERS,
            "eu",
            Some("first-loads"),
            Some("again-loads")
        )
    );
    assert_eq!(
        status(&mut e, ORDERS),
        [
            at("eu", Current, Current),
            at("fr", Current, Current),
            at("us", Missing, Missing),
        ]
    );
    // A page of the last member; a range of a domain without key order is
    // refused with the library's code.
    let last = query(&mut e, REPORT, Span::Last(1), None);
    assert_eq!(last[0].key, "us");
    match e.partition_status(&StatusQuery {
        asset: REPORT,
        span: Span::Range {
            first: "eu".into(),
            last: "fr".into(),
        },
        only: None,
        after: None,
        limit: 16,
    }) {
        Err(Error::Invalid(found)) => assert_eq!(found[0].code, "PARTITION_RANGE_UNORDERED"),
        other => panic!("expected PARTITION_RANGE_UNORDERED, got {other:?}"),
    }

    // The asset selection runs `report` alone: `loads` is skipped and the
    // stored record of orders@eu is read.
    let refresh = RunRequest::with_context(
        Some("refresh".into()),
        context(json!({
            "partitions": { REGIONS: { "keys": ["eu"] } },
            "select": { "assets": [REPORT] },
        })),
    );
    let refresh = e.submit(&plan, &refresh).unwrap();
    assert_eq!(
        state(&mut e, &id(&refresh, "loads")),
        InvocationState::Skipped
    );
    // A later acceptance is the newer record.
    h.controls.advance(1_000);
    let report = admit(&mut e, &worker, &id(&refresh, "report"));
    complete(&mut e, &report, "refresh-report", &["eu"], &[]);
    assert_eq!(status(&mut e, REPORT)[0], at("eu", Current, Current));

    // An asset without a partition binding is refused.
    match e.partition_status(&StatusQuery {
        asset: "sales:unbound",
        span: Span::All,
        only: None,
        after: None,
        limit: 16,
    }) {
        Err(Error::Invalid(found)) => assert_eq!(found[0].code, ASSET_NOT_PARTITIONED),
        other => panic!("expected ASSET_NOT_PARTITIONED, got {other:?}"),
    }
}

/// A rerun of `loads` narrowed to fr re-executes `loads` and `report` on fr
/// only and binds `notes`; eu keeps the parent's records and stays current.
/// A slice outside the parent's selection is refused.
fn slice_rerun<B: Backend>(h: &mut Harness<B>) {
    use Status::*;
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    let plan = plan();
    let run = e
        .submit(&plan, &selecting("parent", &["eu", "fr"]))
        .unwrap();
    let notes = admit(&mut e, &worker, &id(&run, "notes"));
    e.complete(&succeed(&notes, "parent-notes")).unwrap();
    let loads = admit(&mut e, &worker, &id(&run, "loads"));
    complete(&mut e, &loads, "parent-loads", &["eu", "fr"], &[]);
    let report = admit(&mut e, &worker, &id(&run, "report"));
    complete(&mut e, &report, "parent-report", &["eu", "fr"], &[]);

    let narrowed = |keys: &[&str]| Rerun {
        parent: "parent".into(),
        seeds: vec!["loads".into()],
        downstream: true,
        upstream: false,
        partitions: Some(json!({ REGIONS: { "keys": keys } })),
    };
    let preview = e.preview_rerun(&plan, &narrowed(&["fr"])).unwrap();
    let (child, decision) = e
        .rerun(&plan, &request("child"), &narrowed(&["fr"]))
        .unwrap();
    assert_eq!(decision, preview);
    let decided = |task: &str| {
        let found = decision.task(task).unwrap();
        (found.action, found.reason)
    };
    assert_eq!(decided("loads"), (Action::Run, Reason::Selected));
    assert_eq!(decided("report").0, Action::Run);
    assert_eq!(decided("notes"), (Action::Bind, Reason::Reused));
    let coverage = e.slice_coverage(&id(&child, "loads")).unwrap().unwrap();
    assert_eq!(
        coverage.requested[ORDERS].required().collect::<Vec<_>>(),
        ["fr"]
    );
    // The child's selection is the rerun's subset.
    let summary = e.run_summary("child").unwrap().unwrap();
    let stored: serde_json::Value =
        serde_json::from_str(summary.run.context.as_deref().unwrap()).unwrap();
    assert_eq!(stored["partitions"], json!({ REGIONS: { "keys": ["fr"] } }));

    // A later acceptance is the newer record.
    h.controls.advance(1_000);
    let loads = admit(&mut e, &worker, &id(&child, "loads"));
    complete(&mut e, &loads, "child-loads", &["fr"], &[]);
    let report = admit(&mut e, &worker, &id(&child, "report"));
    complete(&mut e, &report, "child-report", &["fr"], &[]);
    assert_eq!(
        status(&mut e, REPORT),
        [
            at("eu", Current, Current),
            at("fr", Current, Current),
            at("us", Missing, Missing),
        ]
    );
    assert_eq!(record_run(&mut e, REPORT, "eu"), "parent");
    assert_eq!(record_run(&mut e, REPORT, "fr"), "child");
    assert_eq!(record_run(&mut e, ORDERS, "eu"), "parent");

    // us is not in the parent's selection.
    for result in [
        e.preview_rerun(&plan, &narrowed(&["us"])),
        e.rerun(&plan, &request("outside"), &narrowed(&["us"]))
            .map(|(_, decision)| decision),
    ] {
        match result {
            Err(Error::Invalid(found)) => {
                assert_eq!(found[0].code, RERUN_PARTITION_OUTSIDE_PARENT, "{found:?}")
            }
            other => panic!("expected RERUN_PARTITION_OUTSIDE_PARENT, got {other:?}"),
        }
    }
    assert!(e.run_summary("outside").unwrap().is_none());
}

/// A fresh run selecting `report` runs it and the task it needs by an
/// `after` edge, skipping the rest (`not_selected`); an exclusion narrows
/// a selection; unknown names are refused, nothing written.
fn fresh_selection<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let mut plan = plan();
    let tail = plan
        .tasks
        .iter_mut()
        .find(|task| task.task == "notes")
        .unwrap();
    tail.after = vec![EdgeSpec::control("loads")];
    let selected = |run: &str, select: serde_json::Value| {
        RunRequest::with_context(
            Some(run.into()),
            context(json!({
                "partitions": { REGIONS: { "keys": ["eu"] } },
                "select": select,
            })),
        )
    };
    let run = e
        .submit(&plan, &selected("notes-only", json!({"tasks": ["notes"]})))
        .unwrap();
    let states: Vec<_> = ["loads", "notes", "report"]
        .into_iter()
        .map(|task| state(&mut e, &id(&run, task)))
        .collect();
    assert_eq!(
        states,
        [
            InvocationState::Ready,
            InvocationState::Waiting,
            InvocationState::Skipped
        ]
    );
    assert_eq!(
        row(&mut e, &id(&run, "report")).failure.as_deref(),
        Some(crate::link::NOT_SELECTED)
    );
    // Exclusion removes `loads` (and with it `notes`) from an asset
    // selection that would run it.
    let mixed = RunRequest::with_context(
        Some("mixed".into()),
        context(json!({
            "partitions": { REGIONS: { "keys": ["eu"] } },
            "select": { "assets": [ORDERS, REPORT] },
            "exclude": ["loads"],
        })),
    );
    let run = e.submit(&plan, &mixed).unwrap();
    assert_eq!(state(&mut e, &id(&run, "loads")), InvocationState::Skipped);
    assert_eq!(state(&mut e, &id(&run, "report")), InvocationState::Ready);
    for (select, code) in [
        (
            json!({"tasks": ["nothing"]}),
            crate::link::SELECT_UNKNOWN_TASK,
        ),
        (
            json!({"assets": ["sales:nothing"]}),
            crate::link::SELECT_UNKNOWN_ASSET,
        ),
        (json!({}), crate::link::SELECT_EMPTY),
        (json!({"task": ["notes"]}), plan::INVALID_RUN_CONTEXT),
    ] {
        match e.submit(&plan, &selected("refused", select)) {
            Err(Error::Invalid(found)) => assert_eq!(found[0].code, code, "{found:?}"),
            other => panic!("expected {code}, got {other:?}"),
        }
    }
    assert!(e.run_summary("refused").unwrap().is_none());
}
