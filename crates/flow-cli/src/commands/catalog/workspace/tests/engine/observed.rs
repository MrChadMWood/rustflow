//! R32-G05: the schemas workers observed when they encoded values, in the
//! read model and as OpenLineage facets, with no cell value anywhere.
use super::*;
use flow_engine::TaskAssets;
use flow_engine::observed::observe;

const ORDERS: &str = "sales:orders";
// Written by polars 2.2.0; every string cell starts with `cell-`.
const V1: &[u8] =
    include_bytes!("../../../../../../../flow-engine/src/observed/fixtures/orders_v1.arrows");
const V2: &[u8] =
    include_bytes!("../../../../../../../flow-engine/src/observed/fixtures/orders_v2.arrows");

fn arrow(stream: &[u8]) -> Vec<u8> {
    [b"\0rustflow:arrow/1\0".as_slice(), b"\x05", stream].concat()
}

/// `loads` materializes ORDERS from an Arrow table (`amount` int64 in the
/// first run, double in the second); `notes` returns a JSON value.
fn observed_run(db: &Path) {
    let mut engine =
        Engine::open(SqliteStore::initialize(db, "workspace:observed").unwrap()).unwrap();
    let default = flow_runtime::exec::python::default_codec_contract();
    let slot = SlotContract {
        slot: "return".into(),
        codec_contract: default.clone(),
        required: true,
        keyed: false,
    };
    let mut loads = spec("loads", TriggerRule::AllSuccess, Vec::new());
    loads.outputs = vec![slot.clone()];
    let mut notes = spec("notes", TriggerRule::AllSuccess, Vec::new());
    notes.outputs = vec![slot];
    let mut plan = PlanSpec::new(vec![loads, notes]);
    plan.assets.insert(
        "loads".into(),
        TaskAssets {
            outputs: BTreeMap::from([(ORDERS.into(), "return".into())]),
            checks: BTreeMap::new(),
            partitions: None,
            expands: None,
        },
    );
    let worker = engine
        .register_worker("observed-worker", "observed-host")
        .unwrap();
    for (n, stream) in [(1, V1), (2, V2)] {
        let run = engine
            .submit(
                &plan,
                &RunRequest {
                    run: Some(format!("observed-{n}")),
                    parameters: identity::blob_digest(b"p"),
                    deadline_at_ms: None,
                    max_running: None,
                    context: None,
                },
            )
            .unwrap();
        let at = |task: &str| InvocationId {
            run: run.run.clone(),
            revision: run.revision.clone(),
            task: task.into(),
        };
        let value = arrow(stream);
        let table =
            Output::inline("return", &default, value.clone()).with_observed(observe(&value));
        assert!(table.observed.is_some());
        complete(&mut engine, &worker, &at("loads"), vec![table]);
        let json = br#"{"note":"cell-json-Z4q"}"#;
        assert_eq!(observe(json), None);
        complete(
            &mut engine,
            &worker,
            &at("notes"),
            vec![Output::inline("return", &default, json.to_vec())],
        );
    }
}

fn fields(amount: &str) -> Value {
    json!([{"name":"order_id","type":"int64","nullable":true},
        {"name":"region","type":"string_view","nullable":true},
        {"name":"amount","type":amount,"nullable":true}])
}

#[test]
fn an_arrow_value_exports_its_observed_schema_and_a_json_value_none() {
    let dir = scratch("engine-observed");
    let db = dir.0.join("engine.db");
    observed_run(&db);
    let projection = project("g1", vec![engine_source(&db)]).unwrap();
    assert_eq!(
        projection.root["data"]["coverage"]["schemas"],
        "observed_only"
    );
    let outputs: Vec<(String, String, Value)> = members(&projection, "invocations")
        .into_iter()
        .map(|i| {
            (
                i["run"]["id"].as_str().unwrap().to_owned(),
                i["task"].as_str().unwrap().to_owned(),
                i["outputs"][0].clone(),
            )
        })
        .collect();
    let output = |run: &str, task: &str| {
        outputs
            .iter()
            .find(|(r, t, _)| r.ends_with(run) && t == task)
            .unwrap_or_else(|| panic!("{run}.{task} in {outputs:?}"))
            .2
            .clone()
    };
    let v1 = output("observed-1", "loads");
    assert_eq!(v1["format"], "arrow/1");
    assert_eq!(v1["schema"]["format"], "arrow/1");
    assert_eq!(v1["schema"]["fields"], fields("int64"));
    assert_eq!(v1["schema"]["rows"], 3);
    let v2 = output("observed-2", "loads");
    assert_eq!(v2["schema"]["fields"], fields("double"));
    assert_ne!(v1["schema"]["digest"], v2["schema"]["digest"]);
    for run in ["observed-1", "observed-2"] {
        let note = output(run, "notes");
        assert_eq!(
            (&note["format"], &note["schema"]),
            (&json!("value/1"), &Value::Null)
        );
    }

    // The asset's page: both schemas, newest first, and each
    // materialization's rows.
    let assets = collection(&projection, "assets");
    let orders = assets.iter().find(|a| a["key"] == ORDERS).unwrap();
    let history = listing(&projection, &orders["links"]["schema_history"]);
    assert_eq!(history.len(), 2, "{history:?}");
    assert_eq!(
        (&history[0]["digest"], &history[1]["digest"]),
        (&v2["schema"]["digest"], &v1["schema"]["digest"])
    );
    assert_eq!(history[0]["fields"], fields("double"));
    assert_eq!(history[1]["type"], "schema_observation");
    assert_eq!(history[1]["provenance"], "observed");
    assert!(history[0]["observed_at"].is_string());
    let summary = file(&projection, &orders["summary"]);
    assert_eq!(summary["data"]["relations"]["schema_history"]["total"], 2);
    let materializations = listing(&projection, &orders["links"]["materializations"]);
    assert_eq!(
        history[0]["materialization"]["id"],
        materializations[0]["id"]
    );
    assert!(materializations.iter().all(|m| m["metadata"]["rows"] == 3));

    // OpenLineage: the standard schema facet and rowCount on the Arrow
    // output; nothing on the JSON one.
    let export = lineage_of(&db);
    let completes: Vec<&Value> = export
        .events
        .iter()
        .filter(|e| {
            e["eventType"] == "COMPLETE"
                && e["job"]["name"].as_str().is_some_and(|n| n.contains('.'))
        })
        .collect();
    assert_eq!(completes.len(), 4, "{completes:?}");
    for event in completes {
        let output = &event["outputs"][0];
        if event["job"]["name"].as_str().unwrap().ends_with(".notes") {
            assert!(output["facets"].get("schema").is_none(), "{output}");
            assert!(output["facets"].get("rflow_schema").is_none(), "{output}");
            assert!(output.get("outputFacets").is_none(), "{output}");
            continue;
        }
        assert_eq!(output["name"], ORDERS);
        let names: Vec<&str> = output["facets"]["schema"]["fields"]
            .as_array()
            .unwrap()
            .iter()
            .map(|f| f["name"].as_str().unwrap())
            .collect();
        assert_eq!(names, ["order_id", "region", "amount"]);
        assert_eq!(output["outputFacets"]["outputStatistics"]["rowCount"], 3);
        let observed = &output["facets"]["rflow_schema"];
        assert_eq!(observed["level"], "observed");
        assert_eq!(observed["format"], "arrow/1");
        assert_eq!(
            observed["fields"][0],
            json!({"name":"order_id","nullable":true})
        );
    }

    // No cell value in any export.
    let mut exported = serde_json::to_vec(&projection.root).unwrap();
    for pack in projection.packs.values() {
        exported.extend(pack);
    }
    exported.extend(serde_json::to_vec(&export.events).unwrap());
    exported.extend(serde_json::to_vec(&export.declared).unwrap());
    assert!(V1.windows(5).any(|w| w == b"cell-"));
    assert!(
        !exported.windows(5).any(|w| w == b"cell-"),
        "a cell value was exported"
    );
}
