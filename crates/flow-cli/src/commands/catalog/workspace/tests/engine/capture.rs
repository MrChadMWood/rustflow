//! Capture at the read model: a capturing task polls source `orders` and
//! lands `sales:orders`; a consumer port applies the versions; an import
//! holds one imported OpenLineage record. The catalog lists the source with
//! its polls and schema history, the consumer with its applications, each
//! materialization with the consumers given it, and the import with its
//! occurrences and claims, never as native authority.
use super::*;
use flow_engine::partition::TaskPorts;
use flow_engine::partition::ports::ConsumerPort;
use flow_engine::sources::{Capture, SourceSpec};
use flow_engine::{Admission, TaskAssets};
use flow_store_api::lineage_import::{self as stored, Acknowledgement, NewOccurrence};
use flow_store_api::sources::PollCoverage;

const ORDERS: &str = "sales:orders";
pub(super) const EVENT: &str = r#"{"eventType":"COMPLETE","eventTime":"2026-12-31T00:00:00Z","run":{"runId":"00000000-0000-4000-8000-000000000001"},"job":{"namespace":"vendor","name":"etl"},"inputs":[{"namespace":"pg","name":"raw_orders"}],"outputs":[{"namespace":"pg","name":"orders"}],"producer":"urn:producer","schemaURL":"https://openlineage.io/spec/2-0-2/OpenLineage.json"}"#;

fn request(run: &str) -> RunRequest {
    RunRequest {
        run: Some(run.into()),
        parameters: identity::blob_digest(b"p"),
        deadline_at_ms: None,
        max_running: None,
        context: None,
    }
}

fn extract_plan() -> PlanSpec {
    let mut plan = PlanSpec::new(vec![spec("extract", TriggerRule::AllSuccess, Vec::new())]);
    plan.sources.insert(
        "extract".into(),
        SourceSpec {
            parameter: "src".into(),
            name: Some("orders".into()),
        },
    );
    plan.assets.insert(
        "extract".into(),
        TaskAssets {
            outputs: BTreeMap::from([(ORDERS.into(), "return".into())]),
            checks: BTreeMap::new(),
            partitions: None,
            expands: None,
        },
    );
    plan
}

fn apply_plan() -> PlanSpec {
    let mut plan = PlanSpec::new(vec![spec("apply", TriggerRule::AllSuccess, Vec::new())]);
    plan.partitions.ports.insert(
        "apply".into(),
        TaskPorts {
            consumes: vec![ConsumerPort {
                parameter: "orders".into(),
                asset: ORDERS.into(),
                consumer: None,
                limit: None,
                versions: Some("all".into()),
                order: None,
                start: None,
                allow_empty: false,
            }],
            ..TaskPorts::default()
        },
    );
    plan
}

fn admit(engine: &mut Engine<SqliteStore>, worker: &str, id: &InvocationId) -> Admission {
    engine
        .claim(worker, &Selector::only(id), 60_000)
        .unwrap()
        .unwrap_or_else(|| panic!("{} admitted", id.task))
}

fn at(run: &flow_engine::Submitted, task: &str) -> InvocationId {
    InvocationId {
        run: run.run.clone(),
        revision: run.revision.clone(),
        task: task.into(),
    }
}

fn envelope(admission: &Admission, commit: &str, capture: Option<Capture>) -> Envelope {
    Envelope {
        fence: admission.fence.clone(),
        commit: commit.into(),
        status: Status::Succeeded,
        outputs: vec![Output::inline(
            "return",
            &identity::blob_digest(b"codec"),
            b"[1]".to_vec(),
        )],
        report: Vec::new(),
        checks: Vec::new(),
        evaluation: None,
        empty: Vec::new(),
        paced: Vec::new(),
        capture,
        consumption: None,
        expanded: None,
    }
}

/// Two polls of `orders` (the second reports a changed schema), each
/// landing a version of `sales:orders`; `apply` confirms both; import
/// `vendor` holds [`EVENT`], projected.
pub(super) fn capture_runs(db: &Path) {
    let mut engine =
        Engine::open(SqliteStore::initialize(db, "workspace:capture").unwrap()).unwrap();
    let worker = engine
        .register_worker("capture-worker", "capture-host")
        .unwrap();
    for (n, ty) in [(1, "int64"), (2, "double")] {
        let run = engine
            .submit(&extract_plan(), &request(&format!("poll-{n}")))
            .unwrap();
        let admission = admit(&mut engine, &worker, &at(&run, "extract"));
        let capture = Capture {
            coverage: PollCoverage::Batch,
            cursor: Some(format!("c{n}")),
            range: Some(json!({"after": n - 1, "through": n}).to_string()),
            gap: None,
            schema: Some(vec![
                ("id".into(), "int64".into()),
                ("amount".into(), ty.into()),
            ]),
        };
        engine
            .complete(&envelope(&admission, &format!("v{n}"), Some(capture)))
            .unwrap();
        while engine.propagate(16).unwrap() {}
    }
    let run = engine.submit(&apply_plan(), &request("apply-1")).unwrap();
    let admission = admit(&mut engine, &worker, &at(&run, "apply"));
    let mut done = envelope(&admission, "apply-1", None);
    done.outputs.clear();
    engine.complete(&done).unwrap();
    while engine.propagate(16).unwrap() {}
    drop(engine);

    let mut store = SqliteStore::open(db).unwrap();
    let line = format!("{EVENT}\n");
    let classified = flow_engine::lineage_import::classify(EVENT.as_bytes());
    let records = [NewOccurrence {
        position: 0,
        length: EVENT.len() as u64,
        sha256: identity::blob_digest(EVENT.as_bytes()),
        raw: Some(EVENT.as_bytes().to_vec()),
        kind: classified.kind,
        error: classified.error,
        event_type: classified.event_type,
        event_time: classified.event_time,
        producer: classified.producer,
        run_id: classified.run_id,
    }];
    let prefix = identity::blob_digest(line.as_bytes());
    let ack = Acknowledgement {
        import: "vendor",
        object: "a.ndjson",
        location: "/srv/inbox",
        expect: None,
        consumed: line.len() as u64,
        prefix_sha256: &prefix,
        records: &records,
    };
    read::session(&mut store, Intent::Write, |s| stored::acknowledge(s, &ack)).unwrap();
    let projection = flow_engine::lineage_import::project(EVENT.as_bytes()).unwrap();
    read::session(&mut store, Intent::Write, |s| {
        stored::record_projection(s, 1, Some(&projection))
    })
    .unwrap();
}

/// Publish the capture workspace to `$WORKSPACE_EXPORT_DIR`, for
/// `web/app/tools/validate.ts` and the browser view tests.
#[test]
#[ignore = "fixture: writes WORKSPACE_EXPORT_DIR"]
fn capture_workspace_fixture() {
    let output = PathBuf::from(std::env::var_os("WORKSPACE_EXPORT_DIR").unwrap());
    let dir = scratch("capture-fixture");
    let db = dir.0.join("engine.db");
    capture_runs(&db);
    publish(&output, vec![engine_source(&db)], &ExportOptions::default()).unwrap();
}

#[test]
fn sources_consumers_and_imported_lineage_project_with_their_relations() {
    let dir = scratch("engine-capture");
    let db = dir.0.join("engine.db");
    capture_runs(&db);
    let projection = project("g1", vec![engine_source(&db)]).unwrap();
    assert_eq!(projection.root["data"]["coverage"]["capture"], "complete");

    let sources = collection(&projection, "sources");
    assert_eq!(sources.len(), 1);
    let source = &sources[0];
    assert_eq!(
        (&source["id"], &source["revision"], &source["cursor"]),
        (&json!("orders"), &json!(2), &json!("c2"))
    );
    assert_eq!(source["task"], "extract");
    assert_eq!(source["counts"]["polls"], 2);
    assert_eq!(source["counts"]["landed"], 2);
    let history = source["schema_history"].as_array().unwrap();
    assert_eq!(history.len(), 2, "each reported schema once");
    assert_eq!(history[1]["fields"][1]["type"], "double");
    let polls = listing(&projection, &source["links"]["polls"]);
    let revisions: Vec<i64> = polls
        .iter()
        .map(|p| p["revision"].as_i64().unwrap())
        .collect();
    assert_eq!(revisions, [2, 1], "newest revision first");
    assert_eq!(polls[0]["run"]["id"], "poll-2");
    assert_eq!(polls[0]["range"], json!({"after": 1, "through": 2}));
    assert_eq!(polls[0]["coverage"], "batch");

    let consumers = collection(&projection, "consumers");
    assert_eq!(consumers.len(), 1);
    let consumer = &consumers[0];
    assert_eq!(consumer["id"], "apply.orders");
    assert_eq!(consumer["asset"]["id"], ORDERS);
    assert_eq!(
        consumer["counts"],
        json!({"pending":0,"admitted":0,"confirmed":2,"skipped":0})
    );
    let applications = listing(&projection, &consumer["links"]["applications"]);
    let given: Vec<(&str, &str)> = applications
        .iter()
        .map(|a| (a["commit"].as_str().unwrap(), a["state"].as_str().unwrap()))
        .collect();
    assert_eq!(given, [("v2", "confirmed"), ("v1", "confirmed")]);
    assert_eq!(applications[0]["run"]["id"], "apply-1");

    // Each materialization names the consumers given it.
    let assets = collection(&projection, "assets");
    let orders = assets.iter().find(|a| a["key"] == ORDERS).unwrap();
    let materializations = listing(&projection, &orders["links"]["materializations"]);
    assert_eq!(materializations.len(), 2);
    for m in &materializations {
        let applied = m["consumers"].as_array().unwrap();
        assert_eq!(applied.len(), 1);
        assert_eq!(applied[0]["consumer"]["id"], "apply.orders");
        assert_eq!(applied[0]["state"], "confirmed");
        assert_eq!(applied[0]["current"], true);
        let id = applications
            .iter()
            .find(|a| a["commit"] == m["commit"])
            .map(|a| &a["materialization"]["id"]);
        assert_eq!(id, Some(&m["id"]));
    }

    let imports = collection(&projection, "lineage_imports");
    assert_eq!(imports.len(), 1);
    let import = &imports[0];
    assert_eq!(import["native_authority"], false);
    assert_eq!(import["location_kind"], "directory");
    assert!(
        import.get("location").is_none(),
        "the location is not exported"
    );
    assert_eq!(import["occurrences"], 1);
    let occurrences = listing(&projection, &import["links"]["occurrences"]);
    assert_eq!(occurrences[0]["text"], EVENT);
    assert_eq!(occurrences[0]["kind"], "run");
    assert_eq!(occurrences[0]["state"], "projected");
    let claims = listing(&projection, &import["links"]["claims"]);
    let datasets: Vec<&Value> = claims.iter().filter(|c| c["kind"] == "dataset").collect();
    assert_eq!(datasets.len(), 2, "{claims:?}");
    assert!(claims.iter().any(|c| c["kind"] == "edge"), "{claims:?}");
}

/// The applying attempt's lineage names the consumed asset as one input
/// dataset with each version it was given; imported events are not
/// re-emitted.
#[test]
fn a_consuming_attempt_emits_its_given_versions_as_one_input_dataset() {
    let dir = scratch("engine-capture-lineage");
    let db = dir.0.join("engine.db");
    capture_runs(&db);
    let export = lineage_of(&db);
    assert!(export.skipped.is_empty(), "{:?}", export.skipped);
    let complete = export
        .events
        .iter()
        .find(|e| e["job"]["name"] == "apply-1.apply" && e["eventType"] == "COMPLETE")
        .expect("the applying attempt completes");
    let inputs = complete["inputs"].as_array().unwrap();
    let orders: Vec<&Value> = inputs.iter().filter(|d| d["name"] == ORDERS).collect();
    assert_eq!(orders.len(), 1, "{inputs:?}");
    let consumed = &orders[0]["facets"]["rflow_consumed"];
    assert!(
        consumed["_schemaURL"]
            .as_str()
            .unwrap()
            .starts_with("urn:rustflow:openlineage:facet:rflow_consumed:1-0-0"),
        "{consumed}"
    );
    assert_eq!(
        (
            &consumed["consumer"],
            &consumed["generation"],
            &consumed["count"]
        ),
        (&json!("apply.orders"), &json!(1), &json!(2))
    );
    let commits: BTreeSet<&str> = consumed["versions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v["commit"].as_str().unwrap())
        .collect();
    assert_eq!(commits, BTreeSet::from(["v1", "v2"]));
    assert!(
        consumed["versions"][0]["materialization"]
            .as_str()
            .unwrap()
            .starts_with("materialization:")
    );
    assert!(
        export
            .events
            .iter()
            .all(|e| e["job"]["namespace"] != "vendor"),
        "imported events are observations, not re-emitted"
    );
}
