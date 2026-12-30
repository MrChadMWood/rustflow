//! A run's resolved selection on every backend (R32-M4-01): any task of a
//! partitioned run reads, per domain, the keys the run selected at its
//! pins (`all` resolved against the membership pinned at submission), and
//! per partitioned asset those keys within its extent, exactly the slices
//! a task recording the asset is asked for. A membership change after
//! submission is not seen; a domain the run does not select resolves to
//! nothing; a selection of every dimension of a multi domain resolves the
//! multi domain to their product.

use super::partitions::{dynamic_regions, grow};
use super::*;
use crate::assets::TaskAssets;
use crate::partition::{
    AssetPartitionSpec, AssetSelection, Dimension, DomainSpec, ExtentSpec, Resolved, RunSelection,
};
use serde_json::json;
use std::collections::BTreeMap;

pub(super) fn cases<B: Backend>() -> Vec<Case<B>> {
    vec![
        (
            "every_task_of_a_partitioned_run_reads_its_pinned_selection",
            pinned_selection,
        ),
        (
            "a_dimension_selection_resolves_its_product_and_leaves_others_unselected",
            composed_selection,
        ),
    ]
}

const ORDERS: &str = "sales:orders";
const KEPT: &str = "sales:kept";
const GRID: &str = "geo:grid";
const PAINT: &str = "geo:paint";
const REGIONS: &str = "regions";

fn selecting(run: &str, selection: serde_json::Value) -> RunRequest {
    let context = plan::context_document(&json!({ "partitions": selection })).unwrap();
    RunRequest::with_context(Some(run.into()), context)
}

fn keyed(slot: &str) -> SlotContract {
    SlotContract {
        slot: slot.into(),
        codec_contract: codec(),
        required: true,
        keyed: false,
    }
}

fn binding(domain: &str, exclude: &[&str]) -> AssetPartitionSpec {
    AssetPartitionSpec {
        domain: domain.into(),
        extent: ExtentSpec {
            exclude: exclude.iter().map(|key| (*key).to_owned()).collect(),
            ..ExtentSpec::default()
        },
    }
}

fn keys(keys: &[&str]) -> Option<Resolved> {
    Some(Resolved::Keys {
        keys: keys.iter().map(|key| (*key).to_owned()).collect(),
        windows: vec![None; keys.len()],
    })
}

/// The keys of each partitioned output an admission requests, by asset.
fn requested(admission: &Admission) -> BTreeMap<String, Vec<String>> {
    admission
        .output_slices
        .iter()
        .map(|port| {
            let keys = port.slices.iter().map(|slice| slice.key.clone()).collect();
            (port.asset.clone(), keys)
        })
        .collect()
}

fn resolved_keys(selection: &RunSelection, asset: &str) -> Vec<String> {
    match &selection.assets[asset].keys {
        Some(Resolved::Keys { keys, .. }) => keys.clone(),
        other => panic!("{asset} resolves to {other:?}"),
    }
}

/// `loads` records `sales:orders` per region (dynamic `regions`, pinned
/// at submission), `plain` records nothing; `sales:kept` is bound to the
/// same domain with `us` outside its extent, recorded by `keeps`.
fn regions_plan() -> PlanSpec {
    let mut loads = task("loads");
    loads.outputs = vec![keyed("asset.0")];
    let mut keeps = task("keeps");
    keeps.outputs = vec![keyed("asset.0")];
    let mut plan = plan_of(vec![loads, keeps, task("plain")]);
    for (task, asset) in [("loads", ORDERS), ("keeps", KEPT)] {
        plan.assets.insert(
            task.into(),
            TaskAssets {
                outputs: BTreeMap::from([(asset.into(), "asset.0".into())]),
                ..TaskAssets::default()
            },
        );
    }
    plan.partitions
        .domains
        .insert(REGIONS.into(), DomainSpec::Dynamic {});
    plan.partitions
        .assets
        .insert(ORDERS.into(), binding(REGIONS, &[]));
    plan.partitions
        .assets
        .insert(KEPT.into(), binding(REGIONS, &["us"]));
    plan
}

/// S12 for every task: `all` resolves against the membership pinned at
/// submission, and a member added afterwards is not seen by that run, only
/// by a fresh one; a key selection (`--partition K`) resolves to exactly
/// its key; an asset's keys are the domain's within its extent and equal
/// the slices its recording task is asked for.
fn pinned_selection<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    let mut store = h.connect();
    dynamic_regions(&mut store);
    grow(&mut e, &["eu", "us"]);
    let plan = regions_plan();
    let bindings = plan.partitions.assets.clone();
    let run = e
        .submit(&plan, &selecting("pinned", json!({ REGIONS: "all" })))
        .unwrap();
    // Membership changes after submission.
    grow(&mut e, &["fr"]);

    let selection = e
        .run_selection("pinned", &bindings)
        .unwrap()
        .expect("the run pins regions");
    assert_eq!(
        selection,
        RunSelection {
            domains: BTreeMap::from([(REGIONS.into(), keys(&["eu", "us"]))]),
            assets: BTreeMap::from([
                (
                    KEPT.into(),
                    AssetSelection {
                        domain: REGIONS.into(),
                        keys: keys(&["eu"]),
                    }
                ),
                (
                    ORDERS.into(),
                    AssetSelection {
                        domain: REGIONS.into(),
                        keys: keys(&["eu", "us"]),
                    }
                ),
            ]),
        }
    );
    // The recording tasks are asked for exactly the asset's keys.
    for (task, asset) in [("loads", ORDERS), ("keeps", KEPT)] {
        let admission = admit(&mut e, &worker, &id(&run, task));
        assert_eq!(
            requested(&admission),
            BTreeMap::from([(asset.to_owned(), resolved_keys(&selection, asset))]),
            "{task}"
        );
    }
    // The plain task's attempt reads the same, after the change.
    admit(&mut e, &worker, &id(&run, "plain"));
    assert_eq!(
        e.run_selection("pinned", &bindings).unwrap(),
        Some(selection)
    );

    // A fresh run sees the new member, in membership order.
    e.submit(&plan, &selecting("later", json!({ REGIONS: "all" })))
        .unwrap();
    let later = e.run_selection("later", &bindings).unwrap().unwrap();
    assert_eq!(later.domains[REGIONS], keys(&["eu", "us", "fr"]));
    assert_eq!(resolved_keys(&later, KEPT), ["eu", "fr"]);

    // `--partition us`: the one key; outside `sales:kept`'s extent.
    let single = e
        .submit(
            &plan,
            &selecting("single", json!({ REGIONS: {"keys": ["us"]} })),
        )
        .unwrap();
    let one = e.run_selection("single", &bindings).unwrap().unwrap();
    assert_eq!(one.domains[REGIONS], keys(&["us"]));
    assert_eq!(resolved_keys(&one, ORDERS), ["us"]);
    assert!(resolved_keys(&one, KEPT).is_empty());
    let admission = admit(&mut e, &worker, &id(&single, "keeps"));
    assert_eq!(
        requested(&admission),
        BTreeMap::from([(KEPT.to_owned(), Vec::new())])
    );

    // A run of a plan without partitions pins nothing.
    e.submit(&plan_of(vec![task("plain")]), &request("bare"))
        .unwrap();
    assert_eq!(e.run_selection("bare", &bindings).unwrap(), None);
}

fn fixed(keys: &[&str]) -> DomainSpec {
    DomainSpec::Static {
        keys: keys.iter().map(|key| (*key).to_owned()).collect(),
    }
}

/// `lands` records `geo:grid` over `grid` (`area` x `code`); `geo:paint`
/// is bound to `colours`, which no run here selects.
fn grid_plan() -> PlanSpec {
    let mut lands = task("lands");
    lands.outputs = vec![keyed("asset.0")];
    let mut plan = plan_of(vec![lands, task("plain")]);
    plan.assets.insert(
        "lands".into(),
        TaskAssets {
            outputs: BTreeMap::from([(GRID.into(), "asset.0".into())]),
            ..TaskAssets::default()
        },
    );
    let facet = &mut plan.partitions;
    facet.domains.insert("areas".into(), fixed(&["eu", "us"]));
    facet.domains.insert("codes".into(), fixed(&["a", "b"]));
    facet.domains.insert("colours".into(), fixed(&["red"]));
    facet.domains.insert(
        "grid".into(),
        DomainSpec::Multi {
            dimensions: vec![
                Dimension {
                    name: "area".into(),
                    domain: "areas".into(),
                },
                Dimension {
                    name: "code".into(),
                    domain: "codes".into(),
                },
            ],
        },
    );
    facet.assets.insert(GRID.into(), binding("grid", &[]));
    facet.assets.insert(PAINT.into(), binding("colours", &[]));
    plan
}

/// Selecting each dimension resolves the multi domain to their product
/// for every task; the product is what the recording task is asked for;
/// an unselected domain, and an asset bound to it, resolve to nothing.
fn composed_selection<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    let plan = grid_plan();
    let bindings = plan.partitions.assets.clone();
    let run = e
        .submit(
            &plan,
            &selecting(
                "grid",
                json!({ "areas": {"keys": ["us", "eu"]}, "codes": "all" }),
            ),
        )
        .unwrap();
    let selection = e.run_selection("grid", &bindings).unwrap().unwrap();
    let product = ["eu|a", "eu|b", "us|a", "us|b"];
    assert_eq!(
        selection.domains,
        BTreeMap::from([
            ("areas".into(), keys(&["eu", "us"])),
            ("codes".into(), keys(&["a", "b"])),
            ("colours".into(), None),
            ("grid".into(), keys(&product)),
        ])
    );
    assert_eq!(resolved_keys(&selection, GRID), product);
    assert_eq!(
        selection.assets[PAINT],
        AssetSelection {
            domain: "colours".into(),
            keys: None,
        }
    );
    let admission = admit(&mut e, &worker, &id(&run, "lands"));
    assert_eq!(
        requested(&admission),
        BTreeMap::from([(
            GRID.to_owned(),
            product.iter().map(|key| (*key).to_owned()).collect()
        )])
    );
}
