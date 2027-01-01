//! R32-G04: recorded asset materializations and check verdicts of an
//! engine deployment, in the read model and as OpenLineage outputs.
use super::*;
use flow_engine::{CheckSpec, ReportedCheck, TaskAssets};
use flow_store_api::{CheckSeverity, CheckVerdict};

const ORDERS: &str = "sales:orders";
const TOTALS: &str = "sales:totals";

fn check(asset: &str, severity: CheckSeverity) -> CheckSpec {
    CheckSpec {
        asset: asset.into(),
        severity,
    }
}

/// `loads` materializes ORDERS (`asset_00`) and TOTALS (`asset_01`) twice:
/// first with `positive` passing and `balanced` failing, then with both
/// passing (the first `runs` of these); `labelled` (warn) is never
/// reported. `report` is a plain task.
fn assets_run(db: &Path, runs: usize) {
    assets_run_with(db, runs, |_| {});
}

/// [`assets_run`] of the plan as `edit` leaves it.
fn assets_run_with(db: &Path, runs: usize, edit: impl Fn(&mut PlanSpec)) {
    let mut engine =
        Engine::open(SqliteStore::initialize(db, "workspace:assets").unwrap()).unwrap();
    let mut loads = spec("loads", TriggerRule::AllSuccess, Vec::new());
    loads.outputs = ["asset_00", "asset_01"]
        .into_iter()
        .map(|slot| SlotContract {
            slot: slot.into(),
            codec_contract: identity::blob_digest(b"codec"),
            required: true,
            keyed: false,
        })
        .collect();
    let mut plan = PlanSpec::new(vec![
        loads,
        spec(
            "report",
            TriggerRule::AllSuccess,
            vec![EdgeSpec::control("loads")],
        ),
    ]);
    plan.assets.insert(
        "loads".into(),
        TaskAssets {
            outputs: BTreeMap::from([
                (ORDERS.into(), "asset_00".into()),
                (TOTALS.into(), "asset_01".into()),
            ]),
            checks: BTreeMap::from([
                ("positive".into(), check(ORDERS, CheckSeverity::Error)),
                ("labelled".into(), check(ORDERS, CheckSeverity::Warn)),
                ("balanced".into(), check(TOTALS, CheckSeverity::Error)),
            ]),
            partitions: None,
            expands: None,
        },
    );
    edit(&mut plan);
    let worker = engine
        .register_worker("asset-worker", "asset-host")
        .unwrap();
    for (n, balanced) in [(1, CheckVerdict::Fail), (2, CheckVerdict::Pass)]
        .into_iter()
        .take(runs)
    {
        let run = engine
            .submit(
                &plan,
                &RunRequest {
                    run: Some(format!("assets-{n}")),
                    parameters: identity::blob_digest(b"p"),
                    deadline_at_ms: None,
                    max_running: None,
                    context: None,
                },
            )
            .unwrap();
        let id = InvocationId {
            run: run.run.clone(),
            revision: run.revision.clone(),
            task: "loads".into(),
        };
        let admission = engine
            .claim(&worker, &Selector::only(&id), 60_000)
            .unwrap()
            .unwrap();
        let output = |slot: &str, bytes: &[u8]| {
            Output::inline(slot, &identity::blob_digest(b"codec"), bytes.to_vec())
        };
        engine
            .complete(&Envelope {
                fence: admission.fence.clone(),
                commit: format!("loads-{n}"),
                status: Status::Succeeded,
                outputs: vec![
                    output("asset_00", format!("[{n},2,3]").as_bytes()),
                    output("asset_01", b"6"),
                ],
                report: Vec::new(),
                checks: vec![
                    ReportedCheck {
                        name: "positive".into(),
                        verdict: CheckVerdict::Pass,
                        partition: None,
                    },
                    ReportedCheck {
                        name: "balanced".into(),
                        verdict: balanced,
                        partition: None,
                    },
                ],
                evaluation: None,
                empty: Vec::new(),
                paced: Vec::new(),
                capture: None,
                consumption: None,
                expanded: None,
            })
            .unwrap();
        while engine.propagate(16).unwrap() {}
    }
}

#[test]
fn an_engine_asset_task_projects_its_materializations_and_verdicts() {
    let dir = scratch("engine-assets");
    let db = dir.0.join("engine.db");
    assets_run(&db, 2);
    let source = engine_source(&db);
    assert_eq!(source.partitions.len(), 4);
    assert_eq!(source.checks.len(), 6);
    let versions = versions(&db);
    let digests = stored_digests(&db);
    for p in &source.partitions {
        let version = p.version.as_deref().unwrap();
        assert!(!digests.iter().any(|d| version.contains(d.as_str())));
        assert!(digests.iter().any(|d| versions.id(d) == version));
    }
    let projection = project("g1", vec![source]).unwrap();
    let assets = collection(&projection, "assets");
    let by_key = |key: &str| {
        assets
            .iter()
            .find(|a| a["key"] == key)
            .unwrap_or_else(|| panic!("{key} in {assets:?}"))
            .clone()
    };
    let orders = by_key(ORDERS);
    let history = listing(&projection, &orders["links"]["materializations"]);
    assert_eq!(history.len(), 2, "both materializations of {ORDERS}");
    assert_eq!(orders["latest_materialization"]["id"], history[0]["id"]);
    assert_eq!(history[0]["commit"], "loads-2");
    let checks = listing(&projection, &orders["links"]["check_results"]);
    let outcomes: BTreeSet<(String, String)> = checks
        .iter()
        .map(|c| {
            (
                c["check"].as_str().unwrap().to_owned(),
                c["outcome"].as_str().unwrap().to_owned(),
            )
        })
        .collect();
    assert!(
        outcomes.contains(&("positive".into(), "passed".into())),
        "{outcomes:?}"
    );
    assert!(
        outcomes.contains(&("labelled".into(), "unavailable".into())),
        "{outcomes:?}"
    );
    // The newest `balanced` passed: TOTALS is healthy again.
    let status = |asset: &Value| file(&projection, &asset["summary"])["data"]["status"].clone();
    assert_eq!(status(&orders)["health"], "healthy");
    assert_eq!(status(&by_key(TOTALS))["health"], "healthy");
    // After the first run only, the failed error check fails TOTALS.
    let first = dir.0.join("first.db");
    assets_run(&first, 1);
    let projection = project("g2", vec![engine_source(&first)]).unwrap();
    let status = rollup(&projection, "asset_status");
    assert_eq!(status[0]["asset"]["id"], TOTALS);
    assert_eq!(status[0]["health"], "check_failed");
    assert_eq!(status[0]["reason"]["summary"], "balanced");
}

#[test]
fn an_engine_asset_task_exports_its_assets_and_assertions_as_outputs() {
    let dir = scratch("engine-assets-lineage");
    let db = dir.0.join("engine.db");
    assets_run(&db, 2);
    let export = lineage_of(&db);
    let versions = versions(&db);
    let completes: Vec<&Value> = export
        .events
        .iter()
        .filter(|e| e["job"]["name"] == "assets-1.loads" || e["job"]["name"] == "assets-2.loads")
        .filter(|e| e["eventType"] == "COMPLETE")
        .collect();
    assert_eq!(completes.len(), 2, "{:?}", export.events);
    // The declared task job names the same asset datasets as its outputs.
    let declared: Vec<&Value> = export
        .declared
        .iter()
        .filter(|e| {
            e["job"]["name"]
                .as_str()
                .is_some_and(|n| n.ends_with(".loads"))
        })
        .collect();
    assert_eq!(declared.len(), 2);
    for event in declared {
        let names: Vec<&str> = event["outputs"]
            .as_array()
            .unwrap()
            .iter()
            .map(|o| o["name"].as_str().unwrap())
            .collect();
        assert_eq!(names, [ORDERS, TOTALS]);
    }
    for (n, complete) in completes.iter().enumerate() {
        let outputs = complete["outputs"].as_array().unwrap();
        let names: Vec<&str> = outputs
            .iter()
            .map(|o| o["name"].as_str().unwrap())
            .collect();
        assert_eq!(names, [ORDERS, TOTALS]);
        for o in outputs {
            assert!(o["namespace"].as_str().unwrap().starts_with("rflow://"));
            let version = version_text(&o["facets"]["version"]["datasetVersion"]);
            assert!(
                stored_digests(&db)
                    .iter()
                    .any(|d| versions.id(d) == version)
            );
            assert!(
                o["outputFacets"]["outputStatistics"]["size"]
                    .as_i64()
                    .unwrap()
                    > 0
            );
            assert_eq!(o["facets"]["rflow_materialization"]["level"], "accepted");
        }
        let assertions = |o: &Value| o["facets"]["dataQualityAssertions"]["assertions"].clone();
        // The warn check `labelled` was not evaluated: no assertion.
        assert_eq!(
            assertions(&outputs[0]),
            json!([{"assertion":"positive","success":true,"severity":"error"}])
        );
        assert_eq!(
            assertions(&outputs[1]),
            json!([{"assertion":"balanced","success":n == 1,"severity":"error"}])
        );
        let verdicts = &outputs[0]["facets"]["rflow_materialization"]["checks"];
        assert_eq!(
            verdicts,
            &json!([{"name":"labelled","severity":"warn","verdict":"not_run"},
                {"name":"positive","severity":"error","verdict":"pass"}])
        );
    }
}

/// Decision D8: an asset that declares its physical dataset is that dataset
/// (namespace and name as declared) in every event of its plan revision,
/// with the asset key as a `symlinks` identifier, and has exactly one
/// DatasetEvent; an asset without one keeps its key in `rflow://ID`.
#[test]
fn a_declared_physical_dataset_names_the_asset_in_every_event() {
    use flow_engine::structure::{AssetStructure, PhysicalDataset};
    let dir = scratch("engine-assets-physical");
    let db = dir.0.join("engine.db");
    assets_run_with(&db, 2, |plan| {
        plan.structure.assets.insert(
            ORDERS.into(),
            AssetStructure {
                dataset: Some(PhysicalDataset {
                    namespace: "s3://lake".into(),
                    name: "sales/orders.json".into(),
                }),
                ..AssetStructure::default()
            },
        );
    });
    let export = lineage_of(&db);
    assert!(export.skipped.is_empty());
    let assets = export.namespace.assets();
    let symlinks = json!([{"namespace":assets,"name":ORDERS,"type":"RFLOW_ASSET"}]);
    let outputs = |e: &Value| -> Vec<(String, String)> {
        e["outputs"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|o| {
                (
                    o["namespace"].as_str().unwrap().to_owned(),
                    o["name"].as_str().unwrap().to_owned(),
                )
            })
            .collect()
    };
    let expected = vec![
        ("s3://lake".to_owned(), "sales/orders.json".to_owned()),
        (assets.clone(), TOTALS.to_owned()),
    ];
    let completes: Vec<&Value> = export
        .events
        .iter()
        .filter(|e| {
            e["eventType"] == "COMPLETE" && e["job"]["name"].as_str().unwrap().ends_with(".loads")
        })
        .collect();
    assert_eq!(completes.len(), 2);
    for complete in &completes {
        assert_eq!(outputs(complete), expected);
        let orders = &complete["outputs"][0];
        assert_eq!(orders["facets"]["symlinks"]["identifiers"], symlinks);
        // The asset's own facets stay: it is still the RustFlow asset.
        assert_eq!(orders["facets"]["rflow_materialization"]["asset"], ORDERS);
        assert!(complete["outputs"][1]["facets"].get("symlinks").is_none());
    }
    let declared_loads: Vec<&Value> = export
        .declared
        .iter()
        .filter(|e| {
            e["job"]["name"]
                .as_str()
                .is_some_and(|n| n.ends_with(".loads"))
        })
        .collect();
    // A code-less plan's DAG is its run: one task job per run.
    assert_eq!(declared_loads.len(), 2);
    for event in declared_loads {
        assert_eq!(outputs(event), expected);
    }
    // Exactly one DatasetEvent per revision, of the declared dataset only.
    let datasets: Vec<&Value> = export
        .declared
        .iter()
        .filter(|e| e.get("dataset").is_some())
        .collect();
    assert_eq!(datasets.len(), 1, "{datasets:?}");
    let dataset = &datasets[0]["dataset"];
    assert_eq!(
        (&dataset["namespace"], &dataset["name"]),
        (&json!("s3://lake"), &json!("sales/orders.json"))
    );
    assert_eq!(dataset["facets"]["symlinks"]["identifiers"], symlinks);
    assert_eq!(
        (
            &dataset["facets"]["rflow_asset"]["asset"],
            &dataset["facets"]["rflow_asset"]["bindings"]
        ),
        (&json!(ORDERS), &json!([]))
    );
    // No event names the asset key as a dataset in the assets namespace.
    for event in export.declared.iter().chain(&export.events) {
        for side in ["inputs", "outputs"] {
            for d in event[side].as_array().into_iter().flatten() {
                assert!(d["name"] != ORDERS, "{event}");
            }
        }
    }
    // The declaration is part of the revision: the same plan without it
    // is another revision, whose events keep the key.
    let plain = dir.0.join("plain.db");
    assets_run(&plain, 1);
    let revision = |db: &Path| -> String {
        let export = lineage_of(db);
        let loads = export
            .declared
            .iter()
            .find(|e| {
                e["job"]["name"]
                    .as_str()
                    .is_some_and(|n| n.ends_with(".loads"))
            })
            .unwrap()
            .clone();
        loads["job"]["facets"]["rflow_task"]["planRevision"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    assert_ne!(revision(&db), revision(&plain));
}
