//! Partition readers: a partitioned engine deployment in the read model and
//! the OpenLineage export. Records are written per slice through the
//! engine API (a keyed success), so this covers per-partition records
//! that the installed route does not write yet.
use super::*;
use flow_engine::partition::{
    AssetPartitionSpec, DomainSpec, ExtentSpec, InputPort, Missing, TaskPorts,
};
use flow_engine::{CheckSpec, ReportedCheck, TaskAssets};
use flow_store_api::{CheckSeverity, CheckVerdict};

const ORDERS: &str = "sales:orders";
const TOTALS: &str = "sales:totals";
const REGIONS: &str = "regions";

fn regions(keys: &[String]) -> DomainSpec {
    DomainSpec::Static {
        keys: keys.to_vec(),
    }
}

fn selecting(run: &str, keys: &[String]) -> RunRequest {
    let context = json!({"partitions": {REGIONS: {"keys": keys}}});
    RunRequest::with_context(
        Some(run.into()),
        flow_engine::context_document(&context).unwrap(),
    )
}

fn invocation(run: &flow_engine::Submitted, task: &str) -> InvocationId {
    InvocationId {
        run: run.run.clone(),
        revision: run.revision.clone(),
        task: task.into(),
    }
}

/// Over the static domain `regions` of `domain`, both runs select its
/// first `selected` keys. `slices.loads` writes ORDERS per selected key
/// through keyed slot `asset_00`, the first `values` keys as values (the
/// rest accepted empty), and the whole TOTALS (`asset_01`); check
/// `positive` passes on the first key and fails on the second. Then
/// `reads.report` reads ORDERS through input `orders` for the same keys
/// and pins each slice.
fn partitioned_runs(db: &Path, domain: &[String], selected: usize, values: usize) {
    let keys = &domain[..selected];
    let mut engine =
        Engine::open(SqliteStore::initialize(db, "workspace:regions").unwrap()).unwrap();
    let codec = identity::blob_digest(b"codec");
    let mut loads = spec("loads", TriggerRule::AllSuccess, Vec::new());
    loads.outputs = ["asset_00", "asset_01"]
        .into_iter()
        .map(|slot| SlotContract {
            slot: slot.into(),
            codec_contract: codec.clone(),
            required: true,
            keyed: false,
        })
        .collect();
    let mut producer = PlanSpec::new(vec![loads]);
    producer.assets.insert(
        "loads".into(),
        TaskAssets {
            outputs: BTreeMap::from([
                (ORDERS.into(), "asset_00".into()),
                (TOTALS.into(), "asset_01".into()),
            ]),
            checks: BTreeMap::from([(
                "positive".into(),
                CheckSpec {
                    asset: ORDERS.into(),
                    severity: CheckSeverity::Error,
                },
            )]),
            partitions: None,
            expands: None,
        },
    );
    producer
        .partitions
        .domains
        .insert(REGIONS.into(), regions(domain));
    producer.partitions.assets.insert(
        ORDERS.into(),
        AssetPartitionSpec {
            domain: REGIONS.into(),
            extent: ExtentSpec::default(),
        },
    );
    let worker = engine
        .register_worker("slice-worker", "slice-host")
        .unwrap();
    let run = engine
        .submit(&producer, &selecting("slices", keys))
        .unwrap();
    let admission = engine
        .claim(&worker, &Selector::only(&invocation(&run, "loads")), 60_000)
        .unwrap()
        .unwrap();
    let mut outputs: Vec<Output> = keys[..values]
        .iter()
        .map(|k| Output::inline(&format!("asset_00@{k}"), &codec, b"[1]".to_vec()))
        .collect();
    outputs.push(Output::inline("asset_01", &codec, b"6".to_vec()));
    let verdicts = [CheckVerdict::Pass, CheckVerdict::Fail];
    engine
        .complete(&Envelope {
            fence: admission.fence.clone(),
            commit: "loads-1".into(),
            status: Status::Succeeded,
            outputs,
            report: Vec::new(),
            checks: keys[..values.min(2)]
                .iter()
                .zip(verdicts)
                .map(|(k, verdict)| ReportedCheck {
                    name: "positive".into(),
                    verdict,
                    partition: Some(k.clone()),
                })
                .collect(),
            evaluation: None,
            empty: keys[values..]
                .iter()
                .map(|k| format!("asset_00@{k}"))
                .collect(),
            paced: Vec::new(),
            capture: None,
            consumption: None,
            expanded: None,
        })
        .unwrap();
    while engine.propagate(16).unwrap() {}

    let mut consumer = PlanSpec::new(vec![spec("report", TriggerRule::AllSuccess, Vec::new())]);
    consumer.partitions = producer.partitions.clone();
    consumer.partitions.ports.insert(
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
    let run = engine.submit(&consumer, &selecting("reads", keys)).unwrap();
    finish(&mut engine, &worker, &invocation(&run, "report"), true, 1);
}

fn keys(n: usize) -> Vec<String> {
    match n {
        3 => vec!["eu".into(), "us".into(), "fr".into()],
        n => (0..n).map(|i| format!("k{i:03}")).collect(),
    }
}

/// Publish the partitioned workspace to `$WORKSPACE_EXPORT_DIR`, for
/// `web/app/tools/validate.ts` and the browser view tests.
#[test]
#[ignore = "fixture: writes WORKSPACE_EXPORT_DIR"]
fn partitioned_workspace_fixture() {
    let output = PathBuf::from(std::env::var_os("WORKSPACE_EXPORT_DIR").unwrap());
    let dir = scratch("partitions-fixture");
    let db = dir.0.join("engine.db");
    let all = keys(3);
    partitioned_runs(&db, &all, 2, 1);
    publish(&output, vec![engine_source(&db)], &ExportOptions::default()).unwrap();
}

/// The S22 partition inspection clause at the read model: the asset states
/// its domain (kind, keys, revision) and each slice's state, a value or
/// accepted empty coverage, with per-slice verdicts; the run states its
/// pinned selection, and the consuming invocation each input slice it
/// pinned and the record that slice names.
#[test]
fn a_partitioned_deployment_projects_its_domain_slices_selection_and_pins() {
    let dir = scratch("engine-partitions");
    let db = dir.0.join("engine.db");
    let all = keys(3);
    partitioned_runs(&db, &all, 2, 1);
    let source = engine_source(&db);
    assert_eq!(source.facts.asset_domains[ORDERS], REGIONS);
    let projection = project("g1", vec![source]).unwrap();
    let assets = collection(&projection, "assets");
    let orders = assets.iter().find(|a| a["key"] == ORDERS).unwrap();
    let dimension = &orders["partitioning"]["dimensions"][0];
    assert_eq!(dimension["name"], REGIONS);
    assert_eq!(dimension["kind"], "static");
    assert_eq!(dimension["values"], json!(["eu", "us", "fr"]));
    assert!(dimension["revision"].as_i64().unwrap() >= 1);
    let totals = assets.iter().find(|a| a["key"] == TOTALS).unwrap();
    assert_eq!(totals["partitioning"], json!({"dimensions":[]}));

    let partitions = listing(&projection, &orders["links"]["partitions"]);
    let states: BTreeMap<&str, (&str, &str)> = partitions
        .iter()
        .map(|p| {
            (
                p["key"].as_str().unwrap(),
                (
                    p["state"].as_str().unwrap(),
                    p["latest"]["type"].as_str().unwrap(),
                ),
            )
        })
        .collect();
    assert_eq!(
        states,
        BTreeMap::from([
            ("eu", ("materialized", "materialization")),
            ("us", ("completed_empty", "coverage")),
        ])
    );
    let values = listing(&projection, &orders["links"]["materializations"]);
    assert_eq!(values.len(), 1);
    assert_eq!(values[0]["partition_key"], "eu");
    let empty = listing(&projection, &orders["links"]["coverage_records"]);
    assert_eq!(empty.len(), 1);
    assert_eq!(empty[0]["partition_key"], "us");
    assert_eq!(empty[0]["outcome"], "completed_empty");
    let checks = listing(&projection, &orders["links"]["check_results"]);
    assert_eq!(checks.len(), 1, "a verdict only over a slice with a value");
    assert_eq!(checks[0]["partition_key"], "eu");
    assert_eq!(checks[0]["outcome"], "passed");

    let runs = collection(&projection, "runs");
    let run = |id: &str| runs.iter().find(|r| r["id"] == id).unwrap();
    for id in ["slices", "reads"] {
        let pinned = &run(id)["partitions"];
        assert_eq!(pinned.as_array().unwrap().len(), 1, "{id}");
        assert_eq!(pinned[0]["domain"], REGIONS);
        assert_eq!(pinned[0]["kind"], "static");
        assert_eq!(pinned[0]["selection"], json!({"keys":["eu","us"]}));
        assert_eq!(pinned[0]["count"], 2);
    }
    let invocations = members(&projection, "invocations");
    let report = invocations.iter().find(|i| i["task"] == "report").unwrap();
    let pins = report["asset_inputs"].as_array().unwrap();
    let shape: Vec<(&str, &str, &str)> = pins
        .iter()
        .map(|p| {
            (
                p["partition_key"].as_str().unwrap(),
                p["state"].as_str().unwrap(),
                p["record"]["type"].as_str().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        shape,
        [
            ("eu", "bound", "materialization"),
            ("us", "empty", "coverage")
        ]
    );
    assert_eq!(pins[0]["record"]["id"], values[0]["id"]);
    assert_eq!(pins[1]["record"]["id"], empty[0]["id"]);
    assert_eq!(pins[0]["source_run"]["id"], "slices");
    assert_eq!(pins[0]["parameter"], "orders");
    let loads = invocations.iter().find(|i| i["task"] == "loads").unwrap();
    assert!(loads.get("asset_inputs").is_none());
}

/// OpenLineage partition facets: the DAG run carries its pinned selection
/// (`rflow_partitions`); a keyed success is one ORDERS output with every
/// slice's record and verdicts (`rflow_slices`, `accepted`) beside the
/// whole TOTALS record; the consumer's attempt names the input slices it
/// was delivered (`pinned`); the declared task jobs state the port's
/// mapping kind, missing policy and domain. Replays are identical.
#[test]
fn a_partitioned_deployment_exports_selection_pinned_inputs_and_slice_records() {
    let dir = scratch("engine-partitions-lineage");
    let db = dir.0.join("engine.db");
    let all = keys(3);
    partitioned_runs(&db, &all, 2, 1);
    let export = lineage_of(&db);
    let again = lineage_of(&db);
    assert_eq!(export.events, again.events);
    assert_eq!(export.declared, again.declared);
    assert!(export.skipped.is_empty(), "{:?}", export.skipped);
    let schema = |facet: &Value, name: &str| {
        assert!(
            facet["_schemaURL"]
                .as_str()
                .unwrap()
                .starts_with(&format!("urn:rustflow:openlineage:facet:{name}:1-0-0")),
            "{facet}"
        );
    };
    let dag_starts: Vec<&Value> = export
        .events
        .iter()
        .filter(|e| e["job"]["name"] == "slices" || e["job"]["name"] == "reads")
        .collect();
    assert!(!dag_starts.is_empty());
    for e in &dag_starts {
        let facet = &e["run"]["facets"]["rflow_partitions"];
        schema(facet, "rflow_partitions");
        assert_eq!(facet["level"], "pinned");
        assert_eq!(facet["selections"][0]["domain"], REGIONS);
        assert_eq!(facet["selections"][0]["kind"], "static");
        assert_eq!(
            facet["selections"][0]["selection"],
            json!({"keys":["eu","us"]})
        );
        assert_eq!(facet["selections"][0]["count"], 2);
    }
    let complete = |job: &str| {
        export
            .events
            .iter()
            .find(|e| e["job"]["name"] == job && e["eventType"] == "COMPLETE")
            .unwrap_or_else(|| panic!("{job} COMPLETE"))
            .clone()
    };
    let loads = complete("slices.loads");
    let outputs = loads["outputs"].as_array().unwrap();
    let names: Vec<&str> = outputs
        .iter()
        .map(|o| o["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, [TOTALS, ORDERS], "one dataset per asset");
    assert!(!outputs[0]["facets"]["rflow_materialization"].is_null());
    let slices = &outputs[1]["facets"]["rflow_slices"];
    schema(slices, "rflow_slices");
    assert_eq!(slices["level"], "accepted");
    assert_eq!(slices["domain"], REGIONS);
    assert_eq!(slices["count"], 2);
    let eu = &slices["slices"][0];
    assert_eq!(
        (&eu["partition"], &eu["state"], &eu["slot"]),
        (&json!("eu"), &json!("value"), &json!("asset_00@eu"))
    );
    assert!(eu["version"].is_string() && eu["materialization"].is_string());
    assert_eq!(eu["checks"][0]["verdict"], "pass");
    let us = &slices["slices"][1];
    assert_eq!(
        (&us["partition"], &us["state"]),
        (&json!("us"), &json!("empty"))
    );
    assert!(us.get("slot").is_none() && us.get("version").is_none());
    let assertions = &outputs[1]["facets"]["dataQualityAssertions"]["assertions"];
    assert_eq!(
        assertions,
        &json!([{"assertion":"positive","success":true,"severity":"error"}])
    );

    let report = complete("reads.report");
    let inputs = report["inputs"].as_array().unwrap();
    assert_eq!(inputs.len(), 1);
    assert_eq!(inputs[0]["name"], ORDERS);
    let pinned = &inputs[0]["facets"]["rflow_slices"];
    assert_eq!(pinned["level"], "pinned");
    assert_eq!(pinned["count"], 2);
    let pins: Vec<(&str, &str, &str)> = pinned["slices"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| {
            (
                s["partition"].as_str().unwrap(),
                s["state"].as_str().unwrap(),
                s["sourceRun"].as_str().unwrap(),
            )
        })
        .collect();
    assert_eq!(pins, [("eu", "bound", "slices"), ("us", "empty", "slices")]);
    assert_eq!(
        pinned["slices"][0]["materialization"],
        eu["materialization"]
    );
    assert_eq!(
        pinned["slices"][1]["materialization"],
        us["materialization"]
    );

    let declared = |job: &str| {
        export
            .declared
            .iter()
            .find(|e| e["job"]["name"] == job)
            .unwrap_or_else(|| panic!("declared {job}"))
            .clone()
    };
    let reads = declared("reads.report");
    let port = &reads["inputs"][0];
    assert_eq!(port["name"], ORDERS);
    let facet = &port["facets"]["rflow_slices"];
    assert_eq!(facet["level"], "declared");
    assert_eq!(facet["domain"], REGIONS);
    assert_eq!(
        facet["ports"],
        json!([{"parameter":"orders","mapping":"inferred","missing":"fail"}])
    );
    let produces = declared("slices.loads");
    let written = produces["outputs"]
        .as_array()
        .unwrap()
        .iter()
        .find(|o| o["name"] == ORDERS)
        .unwrap();
    assert_eq!(
        written["facets"]["rflow_slices"]["ports"],
        json!([{"mapping":"inferred"}])
    );
    assert!(
        declared("reads")["inputs"]
            .as_array()
            .unwrap()
            .iter()
            .any(|d| d["name"] == ORDERS)
    );
}

/// Over 64 slices an event lists none: the count, first and last key and
/// a digest of the full list, so the event stays bounded.
#[test]
fn a_wide_selection_is_summarized_in_a_bounded_event() {
    let dir = scratch("engine-partitions-wide");
    let db = dir.0.join("engine.db");
    let wide = keys(70);
    partitioned_runs(&db, &wide, 70, 2);
    let export = lineage_of(&db);
    assert!(export.skipped.is_empty(), "{:?}", export.skipped);
    for job in ["slices.loads", "reads.report"] {
        let e = export
            .events
            .iter()
            .find(|e| e["job"]["name"] == job && e["eventType"] == "COMPLETE")
            .unwrap();
        let datasets = if job == "reads.report" {
            &e["inputs"]
        } else {
            &e["outputs"]
        };
        let facet = datasets
            .as_array()
            .unwrap()
            .iter()
            .find(|d| d["name"] == ORDERS)
            .unwrap()["facets"]["rflow_slices"]
            .clone();
        assert_eq!(facet["count"], 70, "{job}");
        assert!(facet.get("slices").is_none(), "{job}");
        assert_eq!(facet["first"], "k000", "{job}");
        assert_eq!(facet["last"], "k069", "{job}");
        assert!(
            facet["digest"].as_str().unwrap().starts_with("sha256:"),
            "{job}"
        );
    }
    // A failed check on one slice makes the standard assertion fail.
    let loads = export
        .events
        .iter()
        .find(|e| e["job"]["name"] == "slices.loads" && e["eventType"] == "COMPLETE")
        .unwrap();
    let orders = loads["outputs"]
        .as_array()
        .unwrap()
        .iter()
        .find(|d| d["name"] == ORDERS)
        .unwrap();
    assert_eq!(
        orders["facets"]["dataQualityAssertions"]["assertions"][0]["success"],
        false
    );
    let projection = project("g1", vec![engine_source(&db)]).unwrap();
    let assets = collection(&projection, "assets");
    let orders = assets.iter().find(|a| a["key"] == ORDERS).unwrap();
    assert_eq!(
        listing(&projection, &orders["links"]["partitions"]).len(),
        70
    );
}

/// A bound asset is deployment state: before any record (its producer not
/// yet run) the catalog lists it with its domain, and the run its
/// selection; it has no partition rows, so every declared key is missing.
#[test]
fn a_bound_asset_without_records_states_its_domain_and_the_run_its_selection() {
    let dir = scratch("engine-partitions-bound");
    let db = dir.0.join("engine.db");
    let all = keys(3);
    let mut engine =
        Engine::open(SqliteStore::initialize(&db, "workspace:regions").unwrap()).unwrap();
    let mut loads = spec("loads", TriggerRule::AllSuccess, Vec::new());
    loads.outputs = vec![SlotContract {
        slot: "asset_00".into(),
        codec_contract: identity::blob_digest(b"codec"),
        required: true,
        keyed: false,
    }];
    let mut plan = PlanSpec::new(vec![loads]);
    plan.assets.insert(
        "loads".into(),
        TaskAssets {
            outputs: BTreeMap::from([(ORDERS.into(), "asset_00".into())]),
            checks: BTreeMap::new(),
            partitions: None,
            expands: None,
        },
    );
    plan.partitions
        .domains
        .insert(REGIONS.into(), regions(&all));
    plan.partitions.assets.insert(
        ORDERS.into(),
        AssetPartitionSpec {
            domain: REGIONS.into(),
            extent: ExtentSpec::default(),
        },
    );
    engine
        .submit(&plan, &selecting("pending", &all[..2]))
        .unwrap();
    drop(engine);

    let projection = project("g1", vec![engine_source(&db)]).unwrap();
    let assets = collection(&projection, "assets");
    let orders = assets.iter().find(|a| a["key"] == ORDERS).unwrap();
    let dimension = &orders["partitioning"]["dimensions"][0];
    assert_eq!(
        (&dimension["name"], &dimension["kind"], &dimension["values"]),
        (
            &json!(REGIONS),
            &json!("static"),
            &json!(["eu", "us", "fr"])
        )
    );
    assert!(listing(&projection, &orders["links"]["partitions"]).is_empty());
    let run = collection(&projection, "runs")
        .into_iter()
        .find(|r| r["id"] == "pending")
        .unwrap();
    assert_eq!(
        run["partitions"],
        json!([{"domain": REGIONS, "kind": "static", "revision": dimension["revision"],
                "selection": {"keys": ["eu", "us"]}, "count": 2}])
    );
}
