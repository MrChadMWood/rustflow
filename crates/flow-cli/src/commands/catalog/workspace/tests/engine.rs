//! An engine run on the v2 SQLite store, read through the shared reader and
//! exported as the same `rustflow.read/2` generation the web UI reads.
use super::*;
use crate::commands::catalog::engine_source;
use flow_engine::{
    BodyStarted, EdgeSpec, Engine, Envelope, Output, PlanSpec, RetryPolicy, RunRequest, Selector,
    SlotContract, Status, TaskSpec,
};
use flow_store::v2::SqliteStore;
use flow_store_api::read::{self, Scope};
use flow_store_api::{EdgeKind, Intent, TriggerRule};

fn spec(name: &str, rule: TriggerRule, after: Vec<EdgeSpec>) -> TaskSpec {
    TaskSpec {
        task: name.into(),
        definition: identity::blob_digest(name.as_bytes()),
        inputs: identity::blob_digest(b"inputs"),
        outputs: vec![SlotContract {
            slot: "return".into(),
            codec_contract: identity::blob_digest(b"codec"),
            required: false,
        }],
        loss_policy: LossPolicy::Hold,
        queue: "default".into(),
        trigger_rule: rule,
        retry: None,
        deadline_at_ms: None,
        attempt_timeout_ms: None,
        after,
        writes: Vec::new(),
        once: false,
        checkpoint: None,
    }
}

fn data(predecessor: &str) -> EdgeSpec {
    EdgeSpec {
        predecessor: predecessor.into(),
        kind: EdgeKind::Data,
        slot: Some("return".into()),
        parameter: Some("rows".into()),
        optional: false,
        binding: 0,
    }
}

fn finish(engine: &mut Engine<SqliteStore>, worker: &str, id: &InvocationId, ok: bool, n: u32) {
    let admission = engine
        .claim(worker, &Selector::only(id), 60_000)
        .unwrap()
        .unwrap_or_else(|| panic!("{} admitted", id.task));
    let report = flow_model::native_lifecycle::AttemptReport {
        started_at_ms: Some(1_796_000_000_000),
        finished_at_ms: Some(1_796_000_000_250),
        cpu_ms: Some(12),
        peak_rss_bytes: Some(1 << 20),
        failure_message: (!ok).then(|| "ValueError: bad rows".into()),
    };
    engine
        .complete(&Envelope {
            fence: admission.fence.clone(),
            commit: format!("{}-{n}", id.task),
            status: if ok {
                Status::Succeeded
            } else {
                Status::Failed {
                    class: "error".into(),
                    body_started: BodyStarted::Yes,
                }
            },
            outputs: if ok {
                vec![Output::inline(
                    "return",
                    &identity::blob_digest(b"codec"),
                    *b"[1,2]",
                )]
            } else {
                Vec::new()
            },
            report: serde_json::to_vec(&report).unwrap(),
        })
        .unwrap();
    while engine.propagate(16).unwrap() {}
}

/// `etl`: extract -> clean (DATA `rows`) -> report (DATA), audit (CONTROL,
/// retried once) -> report; report fails, so notify is upstream_failed and
/// the tolerant cleanup is ready. `later` is submitted and not started.
pub(super) fn engine_run(db: &Path) {
    engine_run_in(db, "workspace:engine");
}

fn engine_run_in(db: &Path, namespace: &str) {
    let mut engine = Engine::open(SqliteStore::initialize(db, namespace).unwrap()).unwrap();
    let mut audit = spec(
        "audit",
        TriggerRule::AllSuccess,
        vec![EdgeSpec::control("extract")],
    );
    audit.retry = Some(RetryPolicy::fixed(1, 0));
    let mut tasks = vec![
        spec("extract", TriggerRule::AllSuccess, Vec::new()),
        spec("clean", TriggerRule::AllSuccess, vec![data("extract")]),
        audit,
        spec(
            "report",
            TriggerRule::AllSuccess,
            vec![EdgeSpec::control("audit"), data("clean")],
        ),
        spec(
            "notify",
            TriggerRule::AllSuccess,
            vec![EdgeSpec::control("report")],
        ),
        spec(
            "cleanup",
            TriggerRule::AllDone,
            vec![EdgeSpec::control("report")],
        ),
    ];
    tasks.sort_by(|a, b| a.task.cmp(&b.task));
    let request = |run: &str| RunRequest {
        run: Some(run.into()),
        parameters: identity::blob_digest(b"p"),
        deadline_at_ms: None,
        max_running: None,
    };
    let run = engine
        .submit(&PlanSpec::new(tasks), &request("etl"))
        .unwrap();
    let worker = engine
        .register_worker("engine-worker", "engine-host")
        .unwrap();
    let at = |task: &str| InvocationId {
        run: run.run.clone(),
        revision: run.revision.clone(),
        task: task.into(),
    };
    finish(&mut engine, &worker, &at("extract"), true, 1);
    finish(&mut engine, &worker, &at("clean"), true, 1);
    finish(&mut engine, &worker, &at("audit"), false, 1);
    finish(&mut engine, &worker, &at("audit"), true, 2);
    finish(&mut engine, &worker, &at("report"), false, 1);
    let later = vec![
        spec("first", TriggerRule::AllSuccess, Vec::new()),
        spec(
            "second",
            TriggerRule::AllSuccess,
            vec![EdgeSpec::control("first")],
        ),
    ];
    engine
        .submit(&PlanSpec::new(later), &request("later"))
        .unwrap();
}

pub(super) fn engine_source(db: &Path) -> CatalogWorkspaceSource {
    let mut store = SqliteStore::open(db).unwrap();
    let snapshot = read::session(&mut store, Intent::Read, |s| {
        read::snapshot(s, Scope::Deployment, engine_source::MAX_ROWS)
    })
    .unwrap()
    .unwrap();
    engine_source::source(&snapshot, "sqlite").unwrap()
}

#[test]
fn an_engine_run_on_the_v2_store_projects_into_the_read_model() {
    let dir = scratch("engine-workspace");
    let db = dir.0.join("engine.db");
    engine_run(&db);
    let source = engine_source(&db);
    let incarnation = source.deployment.incarnation.clone();
    let projection = project("g1", vec![source]).unwrap();
    assert_eq!(
        projection.root["data"]["coverage"]["failure_messages"],
        "not_exported"
    );
    let status: BTreeMap<(String, String), String> = members(&projection, "invocations")
        .iter()
        .map(|i| {
            (
                (
                    i["run"]["id"].as_str().unwrap().to_owned(),
                    i["task"].as_str().unwrap().to_owned(),
                ),
                i["status"].as_str().unwrap().to_owned(),
            )
        })
        .collect();
    let expect = [
        ("etl", "audit", "succeeded"),
        ("etl", "clean", "succeeded"),
        ("etl", "cleanup", "ready"),
        ("etl", "extract", "succeeded"),
        ("etl", "notify", "upstream_failed"),
        ("etl", "report", "failed"),
        ("later", "first", "ready"),
        ("later", "second", "waiting"),
    ];
    assert_eq!(
        status,
        expect
            .iter()
            .map(|(r, t, s)| (((*r).into(), (*t).into()), (*s).into()))
            .collect()
    );
    let runs: BTreeMap<String, String> = collection(&projection, "runs")
        .iter()
        .map(|r| {
            (
                r["id"].as_str().unwrap().to_owned(),
                r["status"].as_str().unwrap().to_owned(),
            )
        })
        .collect();
    // Ready cleanup keeps the failed run open; the untried run is queued.
    assert_eq!(runs["etl"], "running");
    assert_eq!(runs["later"], "queued");
    let attempts = members(&projection, "attempts");
    let mut audit: Vec<_> = attempts
        .iter()
        .filter(|a| a["invocation"]["task"] == "audit")
        .map(|a| a["status"].as_str().unwrap().to_owned())
        .collect();
    audit.sort();
    assert_eq!(audit, ["failed", "succeeded"]);
    for attempt in &attempts {
        assert_eq!(attempt["worker"]["deployment"], incarnation.as_str());
        assert_eq!(attempt["clocks"]["start"], "worker_reported");
        assert_eq!(attempt["resources"]["cpu_ms"], 12);
        assert_eq!(attempt["duration_ms"], 250);
    }
    let report = attempts
        .iter()
        .find(|a| a["invocation"]["task"] == "report")
        .unwrap();
    assert_eq!(report["status"], "failed");
    assert_eq!(report["ended_as"], "accepted");
    // The class only, unless the export opts in to redacted messages.
    assert_eq!(
        report["error"],
        json!({"class":"ValueError","message":null})
    );
    let opted = project_with("g2", vec![engine_source(&db)], true).unwrap();
    assert_eq!(
        opted.root["data"]["coverage"]["failure_messages"],
        "redacted"
    );
    let report = members(&opted, "attempts")
        .into_iter()
        .find(|a| a["invocation"]["task"] == "report")
        .unwrap();
    assert_eq!(
        report["error"],
        json!({"class":"ValueError","message":"bad rows"})
    );
    // DATA inputs between accepted successes are verified lineage.
    let mut lineage: Vec<_> = collection(&projection, "lineage_edges")
        .iter()
        .map(|e| {
            (
                e["from"]["task"].as_str().unwrap().to_owned(),
                e["to"]["task"].as_str().unwrap().to_owned(),
                e["evidence"]["parameter"].as_str().unwrap().to_owned(),
                e["confidence"].as_str().unwrap().to_owned(),
            )
        })
        .collect();
    lineage.sort();
    assert_eq!(
        lineage,
        [(
            "extract".to_owned(),
            "clean".to_owned(),
            "rows".to_owned(),
            "verified".to_owned()
        )]
    );
    let workers = collection(&projection, "workers");
    assert_eq!(workers.len(), 1);
    assert_eq!(workers[0]["host"]["name"], "engine-host");

    // Published to a directory as the installed export does.
    let out = dir.0.join("export");
    fs::create_dir(&out).unwrap();
    let reply = publish(&out, vec![engine_source(&db)], &ExportOptions::default()).unwrap();
    assert!(out.join("catalog-v1.json").is_file(), "{reply}");
}

/// `export-workspace` takes each SQLite file in its own format: an
/// execution-engine deployment and an old-route store of one workspace seal
/// into one generation, and the engine file is read without being written.
#[cfg(target_os = "linux")]
#[test]
fn export_workspace_reads_engine_and_old_route_stores_together() {
    let dir = scratch("engine-mixed");
    let old = dir.0.join("old.sqlite");
    let mut store = SqliteTaskStore::initialize(&old, "workspace:engine").unwrap();
    let worker = store.register_worker("worker").unwrap();
    accept(&mut store, &worker, "nightly", "extract");
    drop(store);
    let engine = dir.0.join("engine.db");
    engine_run(&engine);
    let unchanged = fs::read(&engine).unwrap();
    let sources = read_sources(&[old.clone().into(), engine.clone().into()], false).unwrap();
    assert_eq!(
        sources.iter().map(|s| s.data_bindings).collect::<Vec<_>>(),
        ["retained_predecessors", "ordinary_inputs"]
    );
    let out = dir.0.join("export");
    fs::create_dir(&out).unwrap();
    let export = |dbs: &[&Path]| {
        let mut args = vec![
            OsString::from("export-workspace-sqlite"),
            out.clone().into_os_string(),
        ];
        args.extend(dbs.iter().map(|db| db.as_os_str().to_owned()));
        execute(&args)
    };
    let reply = export(&[&engine, &old]).unwrap();
    assert_eq!(reply["sources"], 2);
    let root: Value =
        serde_json::from_slice(&fs::read(out.join("catalog-v1.json")).unwrap()).unwrap();
    assert_eq!(root["data"]["namespace"], "workspace:engine");
    let counts: BTreeMap<String, u64> = root["data"]["cut"]["sources"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| {
            (
                s["deployment"]["id"].as_str().unwrap().to_owned(),
                s["counts"]["runs"].as_u64().unwrap(),
            )
        })
        .collect();
    let engine_incarnation = sources[1].deployment.incarnation.clone();
    assert_eq!(counts[&sources[0].deployment.incarnation], 1);
    assert_eq!(counts[&engine_incarnation], 2);
    assert_eq!(fs::read(&engine).unwrap(), unchanged);
    // Deployments of another workspace are not mixed in, in either format.
    let other = dir.0.join("other.db");
    engine_run_in(&other, "workspace:other");
    assert_eq!(
        export(&[&old, &other]).unwrap_err(),
        Error("CATALOG_SELECTION_UNAVAILABLE")
    );
}

/// Publish the engine-run workspace to `$WORKSPACE_EXPORT_DIR` (browser
/// fixture for the static UI).
#[test]
#[ignore = "fixture: writes WORKSPACE_EXPORT_DIR"]
fn engine_workspace_fixture() {
    let output = PathBuf::from(std::env::var_os("WORKSPACE_EXPORT_DIR").unwrap());
    let dir = scratch("engine-fixture");
    let db = dir.0.join("engine.db");
    engine_run(&db);
    publish(&output, vec![engine_source(&db)], &ExportOptions::default()).unwrap();
}

#[test]
fn an_engine_run_replays_as_identical_standard_openlineage_events() {
    let dir = scratch("engine-lineage");
    let db = dir.0.join("engine.db");
    engine_run(&db);
    let mut store = SqliteStore::open(&db).unwrap();
    let mut read = || {
        read::session(&mut store, Intent::Read, |s| {
            read::snapshot(s, Scope::Run("etl"), engine_source::MAX_ROWS)
        })
        .unwrap()
        .unwrap()
    };
    use crate::commands::catalog::engine_lineage::{Options, events as lineage};
    let snapshot = read();
    let export = lineage(&snapshot, Some("etl"), Options::default()).unwrap();
    assert!(export.skipped.is_empty());
    let events = export.events;
    // Replaying the same store state gives the same bytes.
    assert_eq!(
        lineage(&read(), Some("etl"), Options::default())
            .unwrap()
            .events,
        events
    );
    let summary: Vec<(String, String)> = events
        .iter()
        .map(|e| {
            (
                e["job"]["name"].as_str().unwrap().to_owned(),
                e["eventType"].as_str().unwrap().to_owned(),
            )
        })
        .collect();
    let count = |job: &str, kind: &str| {
        summary
            .iter()
            .filter(|(j, k)| j == job && k == kind)
            .count()
    };
    // The run started; it is not terminal (cleanup is ready).
    assert_eq!(count("etl", "START"), 1);
    assert_eq!(summary.iter().filter(|(j, _)| j == "etl").count(), 1);
    assert_eq!(
        (count("etl.audit", "START"), count("etl.audit", "FAIL")),
        (2, 1)
    );
    assert_eq!(count("etl.audit", "COMPLETE"), 1);
    assert_eq!(count("etl.report", "FAIL"), 1);
    let failed = events
        .iter()
        .find(|e| e["job"]["name"] == "etl.report" && e["eventType"] == "FAIL")
        .unwrap();
    // By default only the failure class leaves the deployment.
    assert_eq!(
        failed["run"]["facets"]["errorMessage"]["message"],
        "ValueError"
    );
    let opted = lineage(
        &snapshot,
        Some("etl"),
        Options {
            failure_messages: true,
        },
    )
    .unwrap()
    .events;
    let failed = opted
        .iter()
        .find(|e| e["job"]["name"] == "etl.report" && e["eventType"] == "FAIL")
        .unwrap();
    assert_eq!(
        failed["run"]["facets"]["errorMessage"]["message"],
        "ValueError: bad rows"
    );
    assert_eq!(count("etl.notify", "START"), 0);
    let clean = events
        .iter()
        .find(|e| e["job"]["name"] == "etl.clean" && e["eventType"] == "COMPLETE")
        .unwrap();
    assert_eq!(clean["inputs"][0]["name"], "etl/extract/return");
    assert_eq!(clean["outputs"][0]["name"], "etl/clean/return");
    assert_eq!(
        clean["run"]["facets"]["parent"]["run"]["runId"],
        events[0]["run"]["runId"]
    );
    assert!(
        events
            .windows(2)
            .all(|w| w[0]["eventTime"].as_str() <= w[1]["eventTime"].as_str())
    );
    let ids: BTreeSet<_> = events
        .iter()
        .filter(|e| e["eventType"] == "START")
        .map(|e| e["run"]["runId"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(
        ids.len(),
        events.iter().filter(|e| e["eventType"] == "START").count()
    );
}
