//! Partitioned submission on every backend (R32-M4-01, PT-03): a run pins
//! each domain its plan uses at submission, and every page of its
//! submission, its explanation and a fresh run read requirements from those
//! pins (S12 at the engine); a direct submission registers what is absent
//! once; refusals come before anything is written.

use super::automation::{read, write};
use super::*;
use crate::assets::TaskAssets;
use crate::partition::{AssetPartitionSpec, DomainSpec, ExtentSpec, InputPort, TaskPorts};
use flow_core::slices::{Grain, SliceState, TimeSpec};
use flow_store_api::partitions::*;
use serde_json::json;
use std::collections::BTreeMap;

pub(super) fn cases<B: Backend>() -> Vec<Case<B>> {
    vec![
        (
            "a_partitioned_run_keeps_its_pinned_members_through_continuation",
            membership_cut,
        ),
        (
            "a_direct_submission_registers_absent_domains_and_bindings_once",
            registration,
        ),
        (
            "partition_refusals_come_before_anything_is_written",
            refusals,
        ),
        (
            "an_invocation_reserves_each_required_output_slice",
            slice_scopes,
        ),
    ]
}

const ORDERS: &str = "sales:orders";
const REGIONS: &str = "regions";

fn codes<T: std::fmt::Debug>(result: Result<T>) -> Vec<&'static str> {
    match result {
        Err(Error::Invalid(found)) => found.into_iter().map(|d| d.code).collect(),
        other => panic!("expected diagnostics, got {other:?}"),
    }
}

fn selecting(run: &str, selection: serde_json::Value) -> RunRequest {
    let context = plan::context_document(&json!({ "partitions": selection })).unwrap();
    RunRequest::with_context(Some(run.into()), context)
}

/// `loads` materializes `sales:orders` (slot `asset.0`), bound to
/// `domain`; `report` after it reads the asset through input `orders`.
fn plan(domain: DomainSpec) -> PlanSpec {
    let mut loads = task("loads");
    loads.outputs = vec![SlotContract {
        slot: "asset.0".into(),
        codec_contract: codec(),
        required: true,
        keyed: false,
    }];
    let mut plan = plan_of(vec![
        loads,
        after("report", TriggerRule::AllSuccess, &["loads"]),
    ]);
    plan.assets.insert(
        "loads".into(),
        TaskAssets {
            outputs: BTreeMap::from([(ORDERS.into(), "asset.0".into())]),
            ..TaskAssets::default()
        },
    );
    plan.partitions.domains.insert(REGIONS.into(), domain);
    plan.partitions.assets.insert(
        ORDERS.into(),
        AssetPartitionSpec {
            domain: REGIONS.into(),
            extent: ExtentSpec::default(),
        },
    );
    plan.partitions.ports.insert(
        "report".into(),
        TaskPorts {
            inputs: vec![InputPort {
                parameter: "orders".into(),
                asset: ORDERS.into(),
                mapping: None,
                missing: Default::default(),
                from: None,
            }],
            outputs: BTreeMap::new(),
            consumes: Vec::new(),
        },
    );
    plan
}

fn regions(keys: &[&str]) -> DomainSpec {
    DomainSpec::Static {
        keys: keys.iter().map(|key| (*key).to_owned()).collect(),
    }
}

/// Dynamic domain `regions` as a project apply registers it: revision 1,
/// its revision row, no members.
pub(super) fn dynamic_regions<S: Store>(store: &mut S) {
    let document = DomainSpec::Dynamic {}.document().unwrap();
    let digest = crate::partition_domains::definition_digest(&document).unwrap();
    write(
        store,
        vec![
            Mutation::Partitions(PartitionMutation::PutDomain {
                expect_revision: None,
                row: PartitionDomainRow {
                    name: REGIONS.into(),
                    kind: DomainKind::Dynamic,
                    state: DomainState::Active,
                    revision: 1,
                    digest: digest.clone(),
                    document: document.clone(),
                    managed_by: "project:sales".into(),
                    changed_generation: 1,
                    changed_at_ms: 1,
                },
            }),
            Mutation::Partitions(PartitionMutation::InsertDomainRevision(DomainRevisionRow {
                domain: REGIONS.into(),
                revision: 1,
                digest,
                document,
                created_at_ms: 1,
            })),
        ],
    )
    .unwrap();
}

pub(super) fn grow<S: Store>(e: &mut Engine<S>, keys: &[&str]) {
    let keys: Vec<String> = keys.iter().map(|key| (*key).to_owned()).collect();
    assert!(
        e.change_membership(REGIONS, &keys, &[], "operator", None)
            .unwrap()
            .changed()
    );
}

fn pins<S: Store>(store: &mut S, run: &str) -> Vec<(String, i64, String, i64)> {
    read(store, |tx| tx.load_run_partitions(run))
        .into_iter()
        .map(|row| (row.domain, row.revision, row.selection, row.count))
        .collect()
}

fn keys(slices: &crate::partition::PortSlices) -> Vec<(&str, SliceState)> {
    slices
        .slices
        .iter()
        .map(|slice| (slice.key.as_str(), slice.state))
        .collect()
}

fn writes<S: Store>(e: &mut Engine<S>, id: &InvocationId) -> String {
    row(e, id).writes
}

fn slice_writes(keys: &[&str]) -> String {
    plan::writes_text(
        &keys
            .iter()
            .map(|key| WriteScope::asset(ORDERS, Some(key)))
            .collect::<Vec<_>>(),
    )
}

/// S12 at the engine: a run selecting `all` of a dynamic domain pins the
/// revision its first page read; a member added before a later page (in a
/// new call) changes neither that page's requirements nor the explanation;
/// a fresh run pins the new revision. Replaying the run key with another
/// selection conflicts.
fn membership_cut<B: Backend>(h: &mut Harness<B>) {
    let limits = Limits {
        submit_page: 1,
        ..Limits::default()
    };
    let mut e = h.engine_with(limits.clone());
    let worker = e.register_worker("worker", "host").unwrap();
    let mut store = h.connect();
    dynamic_regions(&mut store);
    grow(&mut e, &["eu", "us"]);
    let plan = plan(DomainSpec::Dynamic {});
    let all = selecting("pinned", json!({ REGIONS: "all" }));

    // The first page (`loads`) commits, then the submitter loses contact.
    h.controls
        .fail_next_commit(CommitFault::AcknowledgementLost);
    assert!(matches!(e.submit(&plan, &all), Err(Error::CommitUnknown)));
    assert_eq!(
        pins(&mut store, "pinned"),
        [(REGIONS.into(), 2, "\"all\"".into(), 2)]
    );
    grow(&mut e, &["fr"]);

    // Another handle continues it: the second page plans at revision 2.
    let mut resumed = h.engine_with(limits);
    let done = resumed.submit(&plan, &all).unwrap();
    assert!(!done.replayed);
    assert_eq!(
        pins(&mut store, "pinned"),
        [(REGIONS.into(), 2, "\"all\"".into(), 2)]
    );
    assert_eq!(
        writes(&mut e, &id(&done, "loads")),
        slice_writes(&["eu", "us"])
    );
    let report = e
        .explain(&id(&done, "report"), &worker)
        .unwrap()
        .unwrap()
        .partitions
        .expect("report has partitions");
    assert_eq!(
        keys(&report.inputs["orders"]),
        [("eu", SliceState::Required), ("us", SliceState::Required)]
    );
    assert!(report.outputs.is_empty());
    let stored = TaskAssets::parse(&row(&mut e, &id(&done, "report")).assets)
        .unwrap()
        .partitions
        .unwrap();
    assert_eq!(stored.digest, report.digest());
    let loads = e
        .explain(&id(&done, "loads"), &worker)
        .unwrap()
        .unwrap()
        .partitions
        .unwrap();
    assert_eq!(
        keys(&loads.outputs[ORDERS]),
        [("eu", SliceState::Required), ("us", SliceState::Required)]
    );
    assert!(resumed.submit(&plan, &all).unwrap().replayed);
    rejected(
        resumed.submit(
            &plan,
            &selecting("pinned", json!({ REGIONS: {"keys": ["eu"]} })),
        ),
        Rejection::Conflict,
    );

    // A fresh run sees revision 3.
    let later = e
        .submit(&plan, &selecting("later", json!({ REGIONS: "all" })))
        .unwrap();
    assert_eq!(
        pins(&mut store, "later"),
        [(REGIONS.into(), 3, "\"all\"".into(), 3)]
    );
    assert_eq!(
        writes(&mut e, &id(&later, "loads")),
        slice_writes(&["eu", "fr", "us"])
    );
    // The dry run computes the same slices without writing.
    let dry = e
        .plan_slices(
            &plan,
            &selecting("dry", json!({ REGIONS: {"keys": ["us"]} })),
        )
        .unwrap();
    assert_eq!(
        keys(&dry["loads"].outputs[ORDERS]),
        [("us", SliceState::Required)]
    );
    assert!(pins(&mut store, "dry").is_empty());
}

/// A direct submission registers an absent static domain (with its keys as
/// members of revision 1) and an absent binding once (owner `direct`,
/// revision 1), in the definition document a project apply writes; a later
/// run reuses them.
fn registration<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let mut store = h.connect();
    let plan = plan(regions(&["eu", "us"]));
    let first = e
        .submit(
            &plan,
            &selecting("first", json!({ REGIONS: {"keys": ["us"]} })),
        )
        .unwrap();
    let domain = read(&mut store, |tx| tx.load_partition_domain(REGIONS)).unwrap();
    assert_eq!(
        (domain.kind, domain.revision, domain.managed_by.as_str()),
        (DomainKind::Static, 1, "direct")
    );
    let binding = read(&mut store, |tx| tx.load_asset_partition(ORDERS)).unwrap();
    assert_eq!(
        (binding.domain.as_str(), binding.managed_by.as_str()),
        (REGIONS, "direct")
    );
    assert_eq!(binding.digest, plan.partitions.assets[ORDERS].digest());
    let members: Vec<(String, i64, i64)> = read(&mut store, |tx| {
        tx.load_partition_members(REGIONS, 1, None, 10)
    })
    .into_iter()
    .map(|row| (row.key, row.ordinal, row.added_revision))
    .collect();
    assert_eq!(members, [("eu".into(), 0, 1), ("us".into(), 1, 1)]);
    assert_eq!(
        pins(&mut store, "first"),
        [(REGIONS.into(), 1, "{\"keys\":[\"us\"]}".into(), 1)]
    );
    assert_eq!(writes(&mut e, &id(&first, "loads")), slice_writes(&["us"]));

    e.submit(&plan, &selecting("second", json!({ REGIONS: "all" })))
        .unwrap();
    assert_eq!(
        read(&mut store, |tx| tx.load_partition_domain(REGIONS)),
        Some(domain.clone())
    );
    assert_eq!(
        pins(&mut store, "second"),
        [(REGIONS.into(), 1, "\"all\"".into(), 2)]
    );
    // A project apply would adopt the domain: its document is a project's.
    assert_eq!(
        DomainSpec::of_document(&domain.document),
        Some(regions(&["eu", "us"]))
    );
}

/// Each refusal leaves no run: a selection on an unpartitioned plan or of a
/// domain the plan does not use, no selection for a partitioned output,
/// more keys than the port bound, another definition of a registered domain
/// or another binding of a bound asset, and an unregistered time domain
/// (its calendar is pinned by a project apply).
fn refusals<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine_with(Limits {
        port_slices: 2,
        ..Limits::default()
    });
    let mut store = h.connect();
    let absent = |store: &mut B::Store, run: &str| {
        assert!(
            read(store, |tx| tx.load_submit_context(run)).run.is_none(),
            "{run}"
        );
        assert!(pins(store, run).is_empty(), "{run}");
    };
    let plain = plan_of(vec![task("a")]);
    assert_eq!(
        codes(e.submit(&plain, &selecting("plain", json!({ REGIONS: "all" })))),
        ["PARTITION_SELECTION_INVALID"]
    );
    absent(&mut store, "plain");

    let three = plan(regions(&["eu", "fr", "us"]));
    assert_eq!(
        codes(e.submit(&three, &request("unselected"))),
        [
            "PARTITION_SELECTION_REQUIRED",
            "PARTITION_SELECTION_REQUIRED"
        ]
    );
    absent(&mut store, "unselected");
    assert_eq!(
        codes(e.submit(&three, &selecting("other", json!({ "days": "all" })))),
        ["PARTITION_SELECTION_INVALID"]
    );
    absent(&mut store, "other");
    assert_eq!(
        codes(e.submit(&three, &selecting("wide", json!({ REGIONS: "all" })))),
        ["PARTITION_SELECTION_TOO_LARGE"]
    );
    absent(&mut store, "wide");
    assert_eq!(
        codes(e.submit(
            &three,
            &selecting("ghost", json!({ REGIONS: {"keys": ["xx"]} }))
        )),
        ["PARTITION_KEY_INVALID"]
    );
    absent(&mut store, "ghost");
    // Nothing above registered the domain or the binding.
    assert!(read(&mut store, |tx| tx.load_partition_domain(REGIONS)).is_none());
    assert!(read(&mut store, |tx| tx.load_asset_partition(ORDERS)).is_none());

    let two = plan(regions(&["eu", "us"]));
    e.submit(&two, &selecting("two", json!({ REGIONS: "all" })))
        .unwrap();
    assert_eq!(
        codes(e.submit(
            &three,
            &selecting("redefined", json!({ REGIONS: {"keys": ["eu"]} }))
        )),
        ["PARTITION_DOMAIN_CONFLICT"]
    );
    absent(&mut store, "redefined");
    let mut rebound = two.clone();
    rebound
        .partitions
        .assets
        .get_mut(ORDERS)
        .unwrap()
        .extent
        .exclude = vec!["us".into()];
    assert_eq!(
        codes(e.submit(
            &rebound,
            &selecting("rebound", json!({ REGIONS: {"keys": ["eu"]} }))
        )),
        ["ASSET_PARTITION_CONFLICT"]
    );
    absent(&mut store, "rebound");

    let paris = plan(DomainSpec::Time(TimeSpec::new(Grain::Day, "UTC")));
    let mut paris = paris;
    let days = paris.partitions.domains.remove(REGIONS).unwrap();
    paris.partitions.domains.insert("days".into(), days);
    paris.partitions.assets.get_mut(ORDERS).unwrap().domain = "days".into();
    paris.partitions.assets = BTreeMap::from([(
        "sales:daily".to_owned(),
        AssetPartitionSpec {
            domain: "days".into(),
            extent: ExtentSpec::default(),
        },
    )]);
    paris.partitions.ports.clear();
    paris.assets.get_mut("loads").unwrap().outputs =
        BTreeMap::from([("sales:daily".into(), "asset.0".into())]);
    assert_eq!(
        codes(e.submit(
            &paris,
            &selecting("paris", json!({ "days": {"keys": ["2026-01-01"]} }))
        )),
        ["PARTITION_DOMAIN_UNKNOWN"]
    );
    absent(&mut store, "paris");
}

/// An invocation's write scopes are its declared scopes plus one per
/// required output slice; a declared whole-asset scope absorbs them, and
/// more slices than one task may declare reserve the whole asset.
fn slice_scopes<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let names: Vec<String> = (0..300).map(|n| format!("r{n:03}")).collect();
    let wide = plan(DomainSpec::Static {
        keys: names.clone(),
    });
    let many = e
        .submit(&wide, &selecting("many", json!({ REGIONS: "all" })))
        .unwrap();
    assert_eq!(
        writes(&mut e, &id(&many, "loads")),
        plan::writes_text(&[WriteScope::asset(ORDERS, None)])
    );
    let few = e
        .submit(
            &wide,
            &selecting("few", json!({ REGIONS: {"keys": ["r001", "r002"]} })),
        )
        .unwrap();
    assert_eq!(
        writes(&mut e, &id(&few, "loads")),
        slice_writes(&["r001", "r002"])
    );
    // `report` writes nothing: its only port is an input.
    assert_eq!(writes(&mut e, &id(&few, "report")), plan::writes_text(&[]));
    let mut declared = wide.clone();
    declared.tasks[0].writes = vec![WriteScope::asset(ORDERS, None)];
    let whole = e
        .submit(
            &declared,
            &selecting("whole", json!({ REGIONS: {"keys": ["r001"]} })),
        )
        .unwrap();
    assert_eq!(
        writes(&mut e, &id(&whole, "loads")),
        plan::writes_text(&[WriteScope::asset(ORDERS, None)])
    );
}
