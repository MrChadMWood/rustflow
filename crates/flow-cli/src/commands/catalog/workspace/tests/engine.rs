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

mod assets;
mod capture;
mod declared;
mod observed;
mod partitions;

fn spec(name: &str, rule: TriggerRule, after: Vec<EdgeSpec>) -> TaskSpec {
    TaskSpec {
        task: name.into(),
        definition: identity::blob_digest(name.as_bytes()),
        inputs: identity::blob_digest(b"inputs"),
        outputs: vec![SlotContract {
            slot: "return".into(),
            codec_contract: identity::blob_digest(b"codec"),
            required: false,
            keyed: false,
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
        limits: Vec::new(),
        consumption: None,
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
                    retry_after_ms: None,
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
            checks: Vec::new(),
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
        context: None,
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
            ..Options::default()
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

/// The whole-deployment lineage export of the SQLite store at `db`.
fn lineage_of(db: &Path) -> crate::commands::catalog::engine_lineage::Export {
    use crate::commands::catalog::engine_lineage::{Options, events};
    let mut store = SqliteStore::open(db).unwrap();
    let snapshot = read::session(&mut store, Intent::Read, |s| {
        read::snapshot(s, Scope::Deployment, engine_source::MAX_ROWS)
    })
    .unwrap()
    .unwrap();
    events(&snapshot, None, Options::default()).unwrap()
}

/// AU-08: a run a schedule started carries `rflow_trigger` and the
/// standard `nominalTime` on its own events (never on its attempts, whose
/// parent stays the run); a sensor's evaluator run is left out unless
/// evaluations are included, and a manual run has neither facet.
#[test]
fn automation_runs_carry_their_trigger_and_evaluator_runs_are_opt_in() {
    use crate::commands::catalog::engine_lineage::{Options, events};
    let dir = scratch("engine-lineage-trigger");
    let db = dir.0.join("runs.db");
    facts_runs(
        &db,
        "workspace:scratch",
        &["orders-1", "orders-2", "orders-3"],
    );
    let mut store = SqliteStore::open(&db).unwrap();
    let mut snapshot = read::session(&mut store, Intent::Read, |s| {
        read::snapshot(s, Scope::Deployment, engine_source::MAX_ROWS)
    })
    .unwrap()
    .unwrap();
    for r in &mut snapshot.runs {
        r.context = match r.run.as_str() {
            "orders-1" => Some(
                r#"{"automation":"nightly","interval":{"end":"2026-12-25T02:00:00Z","start":"2026-12-24T02:00:00Z"},"key":"20261225T020000Z","kind":"schedule","scheduled_at":"2026-12-25T02:00:00Z"}"#
                    .into(),
            ),
            "orders-2" => Some(
                r#"{"automation":"files","cursor":"c","cursor_revision":2,"key":"eval-2","kind":"sensor"}"#
                    .into(),
            ),
            _ => None,
        };
    }
    let runs_of = |export: &crate::commands::catalog::engine_lineage::Export| {
        export
            .events
            .iter()
            .filter(|e| e["job"]["facets"]["jobType"]["jobType"] == "DAG")
            .cloned()
            .collect::<Vec<_>>()
    };
    let default = events(&snapshot, None, Options::default()).unwrap();
    let own = runs_of(&default);
    let ids: BTreeSet<_> = own
        .iter()
        .map(|e| e["run"]["runId"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(ids.len(), 2, "the evaluator run is left out");
    let ticked: Vec<_> = own
        .iter()
        .filter(|e| !e["run"]["facets"]["rflow_trigger"].is_null())
        .collect();
    assert!(!ticked.is_empty());
    for e in &ticked {
        let trigger = &e["run"]["facets"]["rflow_trigger"];
        assert_eq!(trigger["automation"], "nightly");
        assert_eq!(trigger["kind"], "schedule");
        assert_eq!(trigger["key"], "20261225T020000Z");
        assert_eq!(trigger["level"], "observed");
        assert!(
            trigger["_schemaURL"]
                .as_str()
                .unwrap()
                .starts_with("urn:rustflow:openlineage:facet:rflow_trigger:1-0-0")
        );
        let nominal = &e["run"]["facets"]["nominalTime"];
        assert_eq!(nominal["nominalStartTime"], "2026-12-24T02:00:00Z");
        assert_eq!(nominal["nominalEndTime"], "2026-12-25T02:00:00Z");
    }
    // A manual run has neither facet, and no attempt carries them.
    assert!(own.iter().any(|e| e["run"].get("facets").is_none()));
    assert!(default.events.iter().all(|e| {
        e["job"]["facets"]["jobType"]["jobType"] == "DAG"
            || e["run"]["facets"].get("rflow_trigger").is_none()
    }));
    let included = events(
        &snapshot,
        None,
        Options {
            include_evaluations: true,
            ..Options::default()
        },
    )
    .unwrap();
    let evaluator: Vec<_> = runs_of(&included)
        .into_iter()
        .filter(|e| e["run"]["facets"]["rflow_trigger"]["evaluation"] == true)
        .collect();
    assert!(!evaluator.is_empty());
    assert!(evaluator[0]["run"]["facets"].get("nominalTime").is_none());
}

/// R32-G06: durable emission holds every declared and run event once, the
/// declared ones first, and names a declared event by its plan revision,
/// not its `eventTime`: an export without the revision's first run (as
/// after run retention removed it) gives it another time and the same
/// identity, so it is never emitted again.
#[test]
fn emission_names_declared_events_by_plan_revision_not_event_time() {
    use crate::commands::catalog::engine_lineage::{Options, Place, emission, events};
    let dir = scratch("engine-lineage-emission");
    let db = dir.0.join("runs.db");
    facts_runs(&db, "workspace:scratch", &["orders-1", "orders-2"]);
    let mut store = SqliteStore::open(&db).unwrap();
    let snapshot = read::session(&mut store, Intent::Read, |s| {
        read::snapshot(s, Scope::Deployment, engine_source::MAX_ROWS)
    })
    .unwrap()
    .unwrap();
    let full = events(&snapshot, None, Options::default()).unwrap();
    assert!(!full.declared.is_empty() && !full.events.is_empty());
    let (_, emitted) = emission(&snapshot, false, false, false).unwrap();
    assert_eq!(emitted.len(), full.declared.len() + full.events.len());
    let identities: std::collections::BTreeSet<_> = emitted.iter().map(|e| &e.0).collect();
    assert_eq!(identities.len(), emitted.len(), "an identity repeats");
    let declared = full.declared.len();
    assert!(
        emitted[..declared]
            .iter()
            .all(|e| e.1 != "run" && e.2.is_none() && !e.3)
    );
    assert!(
        emitted[declared..]
            .iter()
            .all(|e| e.1 == "run" && e.2.is_some())
    );
    let declared_ids = |export: &crate::commands::catalog::engine_lineage::Export| {
        export
            .entries
            .iter()
            .filter(|e| matches!(e.at, Place::Declared(_)))
            .map(|e| e.identity.clone())
            .collect::<Vec<_>>()
    };
    let later = events(&snapshot, Some("orders-2"), Options::default()).unwrap();
    assert_ne!(
        later.declared[0]["eventTime"], full.declared[0]["eventTime"],
        "the declared eventTime follows the first exported run"
    );
    assert_eq!(declared_ids(&later), declared_ids(&full));
}

/// R32-G02-1 and R32-G02-3: two runs of one workflow are one job set
/// (`DAG`, `DAG.TASK`) and one value dataset set (`DAG/TASK/SLOT`), with two
/// run IDs per job; every event carries the standard and RustFlow facets
/// with their evidence levels; replay is byte-identical; nothing but names,
/// digests and numbers leaves the deployment.
#[test]
fn two_runs_of_one_workflow_are_one_job_and_dataset_set_with_a_run_id_each() {
    use crate::commands::catalog::engine_lineage::{PRODUCER, RFLOW_ATTEMPT, RFLOW_TASK};
    let dir = scratch("engine-lineage-identity");
    let db = dir.0.join("orders.db");
    facts_runs(&db, "workspace:facts", &["orders-1", "orders-2"]);
    let export = lineage_of(&db);
    assert!(export.skipped.is_empty());
    let events = &export.events;
    let bytes = serde_json::to_vec(events).unwrap();
    assert_eq!(serde_json::to_vec(&lineage_of(&db).events).unwrap(), bytes);

    let dag = "pipelines.orders";
    let jobs: BTreeSet<&str> = events
        .iter()
        .map(|e| e["job"]["name"].as_str().unwrap())
        .collect();
    let expected: BTreeSet<String> = ["", ".extract", ".clean", ".report"]
        .iter()
        .map(|task| format!("{dag}{task}"))
        .collect();
    assert_eq!(
        jobs,
        expected.iter().map(String::as_str).collect::<BTreeSet<_>>()
    );
    for job in &jobs {
        let ids: BTreeSet<&str> = events
            .iter()
            .filter(|e| e["job"]["name"] == *job && e["eventType"] == "START")
            .map(|e| e["run"]["runId"].as_str().unwrap())
            .collect();
        assert_eq!(ids.len(), 2, "{job}: one run ID per run");
    }
    let mut datasets = BTreeSet::new();
    for e in events {
        for side in ["inputs", "outputs"] {
            for d in e[side].as_array().into_iter().flatten() {
                assert_eq!(d["namespace"], export.namespace.values());
                datasets.insert(d["name"].as_str().unwrap().to_owned());
            }
        }
    }
    assert_eq!(
        datasets,
        ["extract", "clean", "report"]
            .iter()
            .map(|task| format!("{dag}/{task}/return"))
            .collect::<BTreeSet<_>>()
    );

    // The facets, each with its producer, schema and evidence level.
    let id = &export.namespace.id;
    assert_eq!(id.len(), 32);
    for e in events {
        assert_eq!(e["producer"], PRODUCER);
        assert!(PRODUCER.starts_with("urn:rustflow:flow-engine:") && PRODUCER.len() > 25);
        assert_eq!(e["job"]["namespace"], format!("rflow://{id}"));
        let job_type = &e["job"]["facets"]["jobType"];
        assert_eq!(
            (&job_type["processingType"], &job_type["integration"]),
            (&json!("BATCH"), &json!("RFLOW"))
        );
        let name = e["job"]["name"].as_str().unwrap();
        if name == dag {
            assert_eq!(job_type["jobType"], "DAG");
            assert!(e["run"].get("facets").is_none());
            continue;
        }
        assert_eq!(job_type["jobType"], "TASK");
        let task = name.strip_prefix("pipelines.orders.").unwrap();
        let declared = &e["job"]["facets"]["rflow_task"];
        assert_eq!(declared["_schemaURL"], RFLOW_TASK);
        assert_eq!(
            (&declared["level"], &declared["dag"], &declared["dagSource"]),
            (&json!("declared"), &json!(dag), &json!("module"))
        );
        assert_eq!(declared["task"], task);
        assert_eq!(declared["code"]["file"], "pipelines/orders.py");
        let facets = &e["run"]["facets"];
        let parent = &facets["parent"];
        assert_eq!(
            parent["job"],
            json!({"namespace":format!("rflow://{id}"),"name":dag})
        );
        assert_eq!(parent["root"]["job"], parent["job"]);
        assert_eq!(parent["root"]["run"], parent["run"]);
        let attempt = &facets["rflow_attempt"];
        assert_eq!(attempt["_schemaURL"], RFLOW_ATTEMPT);
        assert_eq!(
            (&attempt["level"], &attempt["epoch"]),
            (&json!("observed"), &json!(1))
        );
        assert_eq!(
            attempt.get("inputs"),
            (task != "extract")
                .then(|| json!({"level":"supplied"}))
                .as_ref()
        );
        if e["eventType"] == "COMPLETE" {
            let commit = &attempt["outputs"]["commit"];
            assert_eq!(attempt["outputs"]["level"], "accepted");
            assert!(commit.as_str().unwrap().ends_with(&format!("-{task}")));
            let [output] = e["outputs"].as_array().unwrap().as_slice() else {
                panic!("one output: {e}");
            };
            // The keyed version ID: 32 hexadecimal digits, no digest.
            let version = version_text(&output["facets"]["version"]["datasetVersion"]);
            assert!(version.len() == 32 && version.bytes().all(|b| b.is_ascii_hexdigit()));
        } else {
            assert_eq!(
                (&e["eventType"], attempt.get("outputs")),
                (&json!("START"), None)
            );
        }
    }
    // An input names the version its producer's accepted value has.
    let version = |kind: &str, side: &str, task: &str, run: usize| {
        let named: Vec<_> = events
            .iter()
            .filter(|e| e["eventType"] == kind && e["job"]["name"] == format!("{dag}.{task}"))
            .collect();
        named[run][side][0]["facets"]["version"]["datasetVersion"].clone()
    };
    assert_eq!(
        version("COMPLETE", "outputs", "clean", 0),
        version("START", "inputs", "report", 0)
    );

    let text = String::from_utf8(bytes).unwrap();
    for leak in [
        String::from_utf8(secret()).unwrap(),
        "g01-secret".into(),
        "facts-host".into(),
        dir.0.display().to_string(),
        "fetch_rows_from_the_orders_api".into(),
    ] {
        assert!(!text.contains(&leak), "{leak} leaked");
    }
}

/// R32-G02-4: two scratch deployments that share a namespace word have
/// different namespaces; activating a deployment again (as a restore does)
/// keeps its namespace, run IDs and events.
#[test]
fn the_namespace_differs_between_deployments_and_survives_a_new_activation() {
    let dir = scratch("engine-lineage-namespace");
    let (a, b) = (dir.0.join("a.db"), dir.0.join("b.db"));
    facts_runs(&a, "workspace:scratch", &["orders-1"]);
    facts_runs(&b, "workspace:scratch", &["orders-1"]);
    let (first, other) = (lineage_of(&a), lineage_of(&b));
    assert_ne!(first.namespace, other.namespace);
    // The same values in two deployments: different version IDs, and no
    // content digest in either export.
    let dataset_versions = |events: &[Value]| -> Vec<String> {
        events
            .iter()
            .flat_map(|e| e["outputs"].as_array().cloned().unwrap_or_default())
            .map(|o| version_text(&o["facets"]["version"]["datasetVersion"]).to_owned())
            .collect()
    };
    let (ours, theirs) = (
        dataset_versions(&first.events),
        dataset_versions(&other.events),
    );
    assert!(!ours.is_empty() && ours.len() == theirs.len());
    assert!(ours.iter().zip(&theirs).all(|(a, b)| a != b));
    for (db, events) in [(&a, &first.events), (&b, &other.events)] {
        let text = serde_json::to_string(events).unwrap();
        for digest in stored_digests(db) {
            assert!(
                !text.contains(&digest[7..]),
                "a content digest was exported"
            );
        }
    }
    assert_ne!(
        first.events[0]["run"]["runId"],
        other.events[0]["run"]["runId"]
    );
    {
        let store = SqliteStore::open(&a).unwrap();
        let connection = store.connection();
        connection
            .execute_batch(
                "INSERT INTO deployment_incarnation (incarnation, activated_at_ms)
                     SELECT 'reactivated', max(activated_at_ms) + 1 FROM deployment_incarnation;
                 UPDATE deployment SET incarnation = 'reactivated' WHERE singleton = 1;",
            )
            .unwrap();
    }
    let again = lineage_of(&a);
    assert_eq!(again.namespace, first.namespace);
    assert_eq!(
        serde_json::to_vec(&again.events).unwrap(),
        serde_json::to_vec(&first.events).unwrap()
    );
    let mut store = SqliteStore::open(&a).unwrap();
    let snapshot = read::session(&mut store, Intent::Read, |s| {
        read::snapshot(s, Scope::Deployment, engine_source::MAX_ROWS)
    })
    .unwrap()
    .unwrap();
    assert_eq!(snapshot.deployment.incarnation, "reactivated");
    assert_ne!(snapshot.origin, "reactivated");
    let text = serde_json::to_string(&first.events).unwrap();
    assert!(!text.contains(&snapshot.origin) && !text.contains("workspace:scratch"));
}

/// The plan of `facts_run`: three tasks of one bundled module, each with its
/// `def` line and docstring at a known place.
const FACTS_MODULE: &str = "\
\"\"\"Orders pipeline.\"\"\"
import json


def extract():
    \"\"\"Read today's orders.

    Returns one Arrow table.
    \"\"\"
    return fetch_rows_from_the_orders_api()


@task(retry={\"max_retries\": 2, \"delay_ms\": 500})
def clean(
    rows,
):
    'Drop cancelled orders.'
    return [r for r in rows if keep_this_row(r)]


async def report(clean):
    return summarize_the_cleaned_rows(clean)
";

/// A value computed at run time: neither the plan nor its code contains it.
fn secret() -> Vec<u8> {
    ["\"g01-", "secret-", "value-", "7f3a\""]
        .concat()
        .into_bytes()
}

fn complete(
    engine: &mut Engine<SqliteStore>,
    worker: &str,
    id: &InvocationId,
    outputs: Vec<Output>,
) {
    let admission = engine
        .claim(worker, &Selector::only(id), 60_000)
        .unwrap()
        .unwrap_or_else(|| panic!("{} admitted", id.task));
    engine
        .complete(&Envelope {
            fence: admission.fence.clone(),
            commit: format!("{}-{}", id.run, id.task),
            status: Status::Succeeded,
            outputs,
            report: b"{}".to_vec(),
            checks: Vec::new(),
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

/// `pipelines.orders`: extract (Arrow) -> clean (retried, JSON text) ->
/// report (a declared `json` codec), all accepted.
fn facts_run(db: &Path) {
    facts_runs(db, "workspace:facts", &["orders-1"]);
}

/// [`facts_run`]'s plan, run once per name in `runs` on a store of
/// deployment namespace `namespace`.
fn facts_runs(db: &Path, namespace: &str, runs: &[&str]) {
    use flow_runtime::exec::python::{CodeRef, DEFAULT_CODEC, codec_contract};
    let mut engine = Engine::open(SqliteStore::initialize(db, namespace).unwrap()).unwrap();
    let default = codec_contract(DEFAULT_CODEC);
    let json_codec = r#"{"id":"json","version":1}"#;
    let declared = codec_contract(json_codec);
    let slot = |codec: &str| SlotContract {
        slot: "return".into(),
        codec_contract: codec.into(),
        required: true,
        keyed: false,
    };
    let mut extract = spec("extract", TriggerRule::AllSuccess, Vec::new());
    extract.outputs = vec![slot(&default)];
    let mut clean = spec("clean", TriggerRule::AllSuccess, vec![data("extract")]);
    clean.outputs = vec![slot(&default)];
    clean.retry = Some(RetryPolicy::fixed(2, 500));
    let mut report = spec("report", TriggerRule::AllSuccess, vec![data("clean")]);
    report.after[0].parameter = Some("clean".into());
    report.outputs = vec![slot(&declared)];
    let mut tasks = vec![extract, clean, report];
    tasks.sort_by(|a, b| a.task.cmp(&b.task));
    let mut plan = PlanSpec::new(tasks);
    plan.code = Some(CodeRef::single_file("pipelines.orders", FACTS_MODULE).to_code());
    plan.codecs.insert(declared.clone(), json_codec.into());
    let worker = engine
        .register_worker("facts-worker", "facts-host")
        .unwrap();
    for name in runs {
        let run = engine
            .submit(
                &plan,
                &RunRequest {
                    run: Some((*name).into()),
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
        let mut arrow = b"\0rustflow:arrow/1\0".to_vec();
        arrow.extend(secret());
        complete(
            &mut engine,
            &worker,
            &at("extract"),
            vec![Output::inline("return", &default, arrow)],
        );
        complete(
            &mut engine,
            &worker,
            &at("clean"),
            vec![Output::inline("return", &default, secret())],
        );
        complete(
            &mut engine,
            &worker,
            &at("report"),
            vec![Output::inline("return", &declared, secret())],
        );
    }
}

/// R32-G01: a three-task export states each task's file and line,
/// docstring, retry policy and declared slots, each accepted value's size,
/// digest, codec and format, and the run's job; a second read of the
/// unchanged store is the same generation; no value byte, source text or
/// local path is exported.
#[test]
fn an_engine_export_states_code_location_docstring_retry_and_value_metadata() {
    let dir = scratch("engine-facts");
    let db = dir.0.join("facts.db");
    facts_run(&db);
    let projection = project("g1", vec![engine_source(&db)]).unwrap();
    assert_eq!(projection.root["data"]["format"]["version"], "2.3");
    let tasks: BTreeMap<String, Value> = collection(&projection, "tasks")
        .into_iter()
        .map(|t| (t["id"].as_str().unwrap().to_owned(), t))
        .collect();
    let code = |task: &str| &tasks[task]["code"];
    assert_eq!(code("extract")["ref"], "pipelines/orders.py:5");
    assert_eq!(code("clean")["ref"], "pipelines/orders.py:14");
    assert_eq!(code("report")["ref"], "pipelines/orders.py:21");
    let bundle = flow_runtime::exec::python::CodeRef::single_file("pipelines.orders", FACTS_MODULE)
        .identity();
    for (task, line) in [("extract", 5), ("clean", 14), ("report", 21)] {
        let revision = &tasks[task]["code"]["revision"];
        assert_eq!(
            code(task),
            &json!({"ref":format!("pipelines/orders.py:{line}"),"revision":revision,
                "kind":"python-bundle/1","module":"pipelines.orders","function":task,
                "file":"pipelines/orders.py","line":line,"bundle":bundle})
        );
    }
    assert_eq!(
        tasks["extract"]["description"],
        "Read today's orders.\n\nReturns one Arrow table."
    );
    assert_eq!(tasks["clean"]["description"], "Drop cancelled orders.");
    assert_eq!(tasks["report"]["description"], Value::Null);
    assert_eq!(tasks["extract"]["retry_policy"], json!({"max_retries":0}));
    assert_eq!(
        tasks["clean"]["retry_policy"],
        serde_json::to_value(RetryPolicy::fixed(2, 500)).unwrap()
    );
    assert_eq!(tasks["extract"]["inputs"], json!([]));
    assert_eq!(
        tasks["report"]["inputs"],
        json!([{"parameter":"clean","task":{"type":"task","id":"clean",
            "deployment":tasks["report"]["deployment"]["id"]},"slot":"return","optional":false}])
    );
    assert_eq!(
        tasks["clean"]["outputs"],
        json!([{"slot":"return","required":true,"codec":"default/1"}])
    );
    assert_eq!(
        tasks["report"]["outputs"],
        json!([{"slot":"return","required":true,"codec":"json/1"}])
    );
    assert_eq!(tasks["report"]["roles"], json!([]));

    let value = secret();
    let mut arrow = b"\0rustflow:arrow/1\0".to_vec();
    arrow.extend(&value);
    let outputs: BTreeMap<String, Value> = members(&projection, "invocations")
        .into_iter()
        .map(|i| (i["task"].as_str().unwrap().to_owned(), i["outputs"].clone()))
        .collect();
    let key = versions(&db);
    let expect = |bytes: &[u8], codec: &str, format: Value| {
        json!([{"slot":"return","bytes":bytes.len(),"version":key.id(&identity::blob_digest(bytes)),
            "codec":codec,"representation":"inline","format":format,"schema":null}])
    };
    assert_eq!(
        outputs["extract"],
        expect(&arrow, "default/1", json!("arrow/1"))
    );
    assert_eq!(
        outputs["clean"],
        expect(&value, "default/1", json!("value/1"))
    );
    assert_eq!(outputs["report"], expect(&value, "json/1", Value::Null));
    let runs = collection(&projection, "runs");
    assert_eq!(runs[0]["job"], "pipelines.orders");

    // Two exports of one store: the same cut, generation and bodies.
    let again = project("g1", vec![engine_source(&db)]).unwrap();
    let uncaptured = |root: &Value| {
        let mut root = root.clone();
        root["data"]["captured_at"] = Value::Null;
        for source in root["data"]["cut"]["sources"].as_array_mut().unwrap() {
            source["captured_at"] = Value::Null;
        }
        root
    };
    assert_eq!(uncaptured(&projection.root), uncaptured(&again.root));
    assert_eq!(projection.packs, again.packs);
    let generation = |source| {
        select(vec![source])
            .unwrap()
            .generation(&ExportOptions::default())
            .unwrap()
    };
    assert_eq!(
        generation(engine_source(&db)),
        generation(engine_source(&db))
    );

    // Names, digests, sizes and lines only.
    let mut exported = serde_json::to_vec(&projection.root).unwrap();
    for pack in projection.packs.values() {
        exported.extend(pack);
    }
    let contains = |needle: &[u8]| exported.windows(needle.len()).any(|w| w == needle);
    assert!(!contains(b"secret-value"), "a value byte was exported");
    assert!(!contains(b"keep_this_row"), "source text was exported");
    assert!(!contains(b"rustflow:arrow"), "a value tag was exported");
    for digest in stored_digests(&db) {
        assert!(
            !contains(digest.as_bytes()) && !contains(&digest.as_bytes()[7..]),
            "a value's content digest was exported"
        );
    }
    assert!(
        !contains(dir.0.to_str().unwrap().as_bytes()),
        "a local path was exported"
    );
}

/// The version key of the store at `db`.
fn versions(db: &Path) -> read::VersionKey {
    let mut store = SqliteStore::open(db).unwrap();
    read::session(&mut store, Intent::Read, read::version_key).unwrap()
}

/// Every content and outcome digest in the store at `db`: never exported.
fn stored_digests(db: &Path) -> Vec<String> {
    let store = SqliteStore::open(db).unwrap();
    let connection = store.connection();
    let mut statement = connection
        .prepare("SELECT digest FROM output UNION ALL SELECT outcome FROM acceptance")
        .unwrap();
    let digests: Vec<String> = statement
        .query_map([], |row| row.get(0))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    assert!(!digests.is_empty());
    digests
}

fn version_text(value: &Value) -> &str {
    value.as_str().expect("a version ID")
}

/// AU-08: an engine automation projects into the Automations collection
/// with its state, definition, next due, evaluations (with explanation) and
/// requests linked to their runs, and the run it started says so.
#[test]
fn an_engine_automation_and_the_run_it_started_project_into_the_read_model() {
    use flow_store_api::{
        AutomationEvaluationRow, AutomationKind, AutomationRequestRow, AutomationRow,
        AutomationState, CommitOutcome, EvaluationResult, Mutation, RequestState, Store, Tx,
    };
    let dir = scratch("engine-automation");
    let db = dir.0.join("engine.db");
    engine_run(&db);
    let document = r#"[{"origin":"explicit","path":"every","source":"rflow_project.yml:3","value":"1h"},{"origin":"explicit","path":"flow","source":"rflow_project.yml:2","value":"etl"}]"#;
    let context = r#"{"automation":"hourly","interval":{"end":"2026-12-25T02:00:00Z","start":"2026-12-25T01:00:00Z"},"key":"20261225T020000Z","kind":"schedule","scheduled_at":"2026-12-25T02:00:00Z"}"#;
    let mut store = SqliteStore::open(&db).unwrap();
    let mut tx = store.begin(Intent::Write).unwrap();
    tx.apply(vec![
        Mutation::InsertAutomation(AutomationRow {
            name: "hourly".into(),
            kind: AutomationKind::Schedule,
            flow: Some("etl".into()),
            state: AutomationState::Active,
            digest: identity::blob_digest(document.as_bytes()),
            document: document.into(),
            managed_by: "project:sales".into(),
            changed_generation: 1,
            pinned_revision: None,
            cursor: Some("1798160400000".into()),
            revision: 1,
            evaluation: 1,
            evaluation_run: None,
            due_at_ms: Some(1_798_164_000_000),
            paused_at_ms: None,
            last_evaluated_at_ms: Some(1_798_160_400_000),
            last_result: Some(EvaluationResult::Requested),
            changed_at_ms: 1_798_160_400_000,
        }),
        Mutation::InsertEvaluation(AutomationEvaluationRow {
            automation: "hourly".into(),
            evaluation: 1,
            at_ms: 1_798_160_400_000,
            result: EvaluationResult::Requested,
            revision_before: 0,
            revision_after: 1,
            requests: 1,
            cut: None,
            explanation: r#"[{"code":"due","tick":"20261225T020000Z"}]"#.into(),
            run: None,
        }),
        Mutation::InsertRequest(AutomationRequestRow {
            automation: "hourly".into(),
            key: "20261225T020000Z".into(),
            flow: "etl".into(),
            payload_digest: identity::blob_digest(context.as_bytes()),
            context: context.into(),
            evaluation: 1,
            member: None,
            created_at_ms: 1_798_160_400_000,
            state: RequestState::Dispatched,
            reason: None,
            not_before_ms: 1_798_160_400_000,
            run: Some("etl".into()),
            revision: Some(identity::blob_digest(b"revision")),
            dispatched_at_ms: Some(1_798_160_400_001),
            outcome: None,
            finished_at_ms: None,
        }),
    ])
    .unwrap();
    assert_eq!(tx.commit().unwrap(), CommitOutcome::Committed);
    let mut snapshot = read::session(&mut store, Intent::Read, |s| {
        read::snapshot(s, Scope::Deployment, engine_source::MAX_ROWS)
    })
    .unwrap()
    .unwrap();
    assert_eq!(snapshot.automations.len(), 1);
    assert_eq!(snapshot.automation_requests.len(), 1);
    assert_eq!(snapshot.automation_evaluations.len(), 1);
    // The run's context as dispatch stores it (the fixture run was
    // submitted without one).
    for run in &mut snapshot.runs {
        if run.run == "etl" {
            run.context = Some(context.into());
        }
    }
    let source = engine_source::source(&snapshot, "sqlite").unwrap();
    let projection = project("g1", vec![source]).unwrap();
    let autos = collection(&projection, "automations");
    assert_eq!(autos.len(), 1);
    let a = &autos[0];
    assert_eq!(a["kind"], "schedule");
    assert_eq!(a["state"], "active");
    assert_eq!(a["flow"], "etl");
    assert_eq!(a["spec"], "1h");
    assert_eq!(a["definition"]["every"], "1h");
    assert_eq!(a["next_due_at"], "2026-12-25T02:00:00.000Z");
    assert_eq!(a["last_result"], "requested");
    assert_eq!(a["explanation"][0]["code"], "due");
    assert_eq!(a["requests"][0]["run"]["id"], "etl");
    assert_eq!(a["request_counts"]["dispatched"], 1);
    let evaluations = listing(&projection, &a["links"]["evaluations"]);
    assert_eq!(evaluations.len(), 1);
    assert_eq!(evaluations[0]["id"], "hourly:1");
    assert_eq!(evaluations[0]["requests"][0]["id"], "etl");
    assert_eq!(collection(&projection, "automation_evaluations").len(), 1);
    let runs = collection(&projection, "runs");
    let etl = runs.iter().find(|r| r["id"] == "etl").unwrap();
    assert_eq!(etl["trigger"]["kind"], "schedule");
    assert_eq!(etl["trigger"]["source"]["id"], "hourly");
    assert_eq!(etl["trigger"]["key"], "20261225T020000Z");
    assert_eq!(etl["trigger"]["scheduled_at"], "2026-12-25T02:00:00.000Z");
    let later = runs.iter().find(|r| r["id"] == "later").unwrap();
    assert!(later["trigger"].is_null(), "a manual run has no trigger");
}

/// Two days of an interval-ordered `load` on stream `daily`: day 1 is
/// admitted at the start boundary and succeeds, day 2 is admitted after it
/// and fails, so day 3 is settled `skipped` before execution.
fn ordered_runs(db: &Path) {
    let mut engine =
        Engine::open(SqliteStore::initialize(db, "workspace:ordered").unwrap()).unwrap();
    let mut plan = PlanSpec::new(vec![spec("load", TriggerRule::AllSuccess, Vec::new())]);
    plan.order.insert(
        "load".into(),
        json!({"by":"interval","after":"previous","requires":"succeeded","otherwise":"skip",
            "unit":"strict","stream":"daily","start":"20260102T000000Z"}),
    );
    let worker = engine
        .register_worker("order-worker", "order-host")
        .unwrap();
    let at = |day: u32| format!("2026-01-{day:02}T00:00:00Z");
    for (day, ok) in [(2, Some(true)), (3, Some(false)), (4, None)] {
        let context = json!({"automation":"daily","kind":"schedule",
            "key":format!("202601{day:02}T000000Z"),"scheduled_at":at(day),
            "interval":{"start":at(day - 1),"end":at(day)}});
        let request = RunRequest::with_context(
            Some(format!("day{}", day - 1)),
            flow_engine::context_document(&context).unwrap(),
        );
        let run = engine.submit(&plan, &request).unwrap();
        let id = InvocationId {
            run: run.run.clone(),
            revision: run.revision.clone(),
            task: "load".into(),
        };
        match ok {
            Some(ok) => finish(&mut engine, &worker, &id, ok, day),
            None => assert!(
                engine
                    .claim(&worker, &Selector::only(&id), 60_000)
                    .unwrap()
                    .is_none()
            ),
        }
    }
}

/// Publish the ordered-run workspace to `$WORKSPACE_EXPORT_DIR`, for
/// `web/app/tools/validate.ts`.
#[test]
#[ignore = "fixture: writes WORKSPACE_EXPORT_DIR"]
fn ordered_workspace_fixture() {
    let output = PathBuf::from(std::env::var_os("WORKSPACE_EXPORT_DIR").unwrap());
    let dir = scratch("ordered-fixture");
    let db = dir.0.join("engine.db");
    ordered_runs(&db);
    publish(&output, vec![engine_source(&db)], &ExportOptions::default()).unwrap();
}

#[test]
fn ordered_runs_project_their_stream_units_and_gate_decisions() {
    let dir = scratch("engine-ordered");
    let db = dir.0.join("engine.db");
    ordered_runs(&db);
    let projection = project("g1", vec![engine_source(&db)]).unwrap();
    assert_eq!(projection.root["data"]["coverage"]["streams"], "complete");
    let streams = collection(&projection, "streams");
    assert_eq!(streams.len(), 1);
    let daily = &streams[0];
    assert_eq!(daily["type"], "stream");
    assert_eq!(daily["id"], "daily");
    assert_eq!(daily["start"], "20260102T000000Z");
    assert_eq!(daily["newest_with_facts"], "20260102T000000Z");
    assert_eq!(daily["counts"]["units"], 3);
    assert_eq!(daily["counts"]["with_facts"], 1);
    let units = listing(&projection, &daily["links"]["units"]);
    let positions: Vec<_> = units.iter().map(|u| u["position"].clone()).collect();
    assert_eq!(
        positions,
        ["20260104T000000Z", "20260103T000000Z", "20260102T000000Z"]
    );
    assert_eq!(units[2]["facts"], json!(["succeeded"]));
    assert_eq!(units[2]["evidence"]["run"]["id"], "day1");
    assert_eq!(units[2]["evidence"]["commit"], "load-2");
    assert!(units[0]["evidence"].is_null());
    assert_eq!(units[0]["occupants"][0]["state"], "skipped");
    let invocations = members(&projection, "invocations");
    let of = |run: &str| invocations.iter().find(|i| i["run"]["id"] == run).unwrap();
    for (run, position, kind, reason) in [
        ("day1", "20260102T000000Z", "admitted", "start_boundary"),
        ("day2", "20260103T000000Z", "admitted", "satisfied"),
        ("day3", "20260104T000000Z", "skipped", "unsatisfied"),
    ] {
        let i = of(run);
        assert_eq!(i["order"][0]["stream"]["id"], "daily", "{run}");
        assert_eq!(i["order"][0]["position"], position, "{run}");
        assert_eq!(i["gate_decisions"][0]["kind"], kind, "{run}");
        assert_eq!(i["gate_decisions"][0]["gates"]["reason"], reason, "{run}");
    }
    assert_eq!(of("day3")["status"], "skipped");

    // Each admitted attempt's lineage events carry the unit and the
    // decision that admitted it.
    let lineage = lineage_of(&db);
    let gated: Vec<_> = lineage
        .events
        .iter()
        .filter(|e| !e["run"]["facets"]["rflow_gate"].is_null())
        .collect();
    assert!(!gated.is_empty());
    for e in &gated {
        let gate = &e["run"]["facets"]["rflow_gate"];
        assert_eq!(gate["level"], "observed");
        assert!(
            gate["_schemaURL"]
                .as_str()
                .unwrap()
                .starts_with("urn:rustflow:openlineage:facet:rflow_gate:1-0-0")
        );
        assert_eq!(gate["units"][0]["stream"], "daily");
        assert_eq!(gate["decision"]["kind"], "admitted");
    }
    assert!(
        gated.iter().any(
            |e| e["run"]["facets"]["rflow_gate"]["decision"]["gates"]["reason"] == "satisfied"
        )
    );
}

/// A stored flow document of `generate.*` override values.
fn flow_document(name: &str, values: &[(&str, Value)]) -> read::FlowDocument {
    read::FlowDocument {
        name: name.into(),
        document: Value::Array(
            values
                .iter()
                .map(|(path, value)| {
                    json!({"path":format!("generate.{path}"),"value":value,
                        "origin":"explicit","source":"rflow_project.yml:9"})
                })
                .collect(),
        )
        .to_string(),
    }
}

/// PC-09: the catalog and lineage exports apply each registered flow's
/// `generate.*` overrides, and carry task source only with
/// `source-in-exports`: a flow with `lineage.emit: false` and
/// `catalog.export: false` has no run in either, and a flow with
/// `source-in-exports: false` hides the source of its plan revision.
#[test]
fn exports_apply_flow_overrides_and_carry_source_only_when_asked() {
    use crate::commands::catalog::engine_lineage::{Options, events};
    let dir = scratch("engine-overrides");
    let db = dir.0.join("facts.db");
    facts_runs(&db, "workspace:overrides", &["etl-1", "hr-1"]);
    let mut store = SqliteStore::open(&db).unwrap();
    let mut snapshot = read::session(&mut store, Intent::Read, |s| {
        read::snapshot(s, Scope::Deployment, engine_source::MAX_ROWS)
    })
    .unwrap()
    .unwrap();
    for run in &mut snapshot.runs {
        run.flow = Some(
            if run.run == "etl-1" {
                "etl.orders"
            } else {
                "hr.payroll"
            }
            .into(),
        );
    }
    snapshot.flows = vec![flow_document(
        "hr.payroll",
        &[
            ("catalog.export", json!(false)),
            ("lineage.emit", json!(false)),
        ],
    )];
    let runs = |source: &CatalogWorkspaceSource| -> BTreeSet<String> {
        source
            .invocations
            .iter()
            .map(|i| i.id.run.clone())
            .collect()
    };
    let with_source = engine_source::export(&snapshot, "sqlite", true).unwrap();
    assert_eq!(runs(&with_source), BTreeSet::from(["etl-1".to_owned()]));
    let extract = with_source
        .facts
        .tasks
        .iter()
        .find(|t| t.task == "extract")
        .unwrap();
    let text = extract.source.as_deref().unwrap();
    assert!(
        text.starts_with("def extract():") && text.contains("orders_api()"),
        "{text}"
    );
    assert!(!text.contains("@task"), "{text}");
    let projection = project("g1", vec![with_source]).unwrap();
    let tasks = collection(&projection, "tasks");
    assert!(
        tasks.iter().all(|t| t["code"]["source"].is_string()),
        "{tasks:?}"
    );
    // Without the option, or read beside old-route sources, no source.
    let plain = engine_source::export(&snapshot, "sqlite", false).unwrap();
    assert!(plain.facts.tasks.iter().all(|t| t.source.is_none()));
    let all = engine_source::source(&snapshot, "sqlite").unwrap();
    assert_eq!(runs(&all).len(), 2);
    assert!(all.facts.tasks.iter().all(|t| t.source.is_none()));

    let lineage = |snapshot: &read::Snapshot, options: Options| {
        let export = events(snapshot, None, options).unwrap();
        [export.declared, export.events].concat()
    };
    let emitted = lineage(
        &snapshot,
        Options {
            source: true,
            ..Options::default()
        },
    );
    let text = serde_json::to_string(&emitted).unwrap();
    assert!(
        !text.contains("hr-1") && text.contains("etl-1"),
        "lineage of hr-1"
    );
    let dag_starts = emitted
        .iter()
        .filter(|e| e["eventType"] == "START" && e["job"]["facets"]["jobType"]["jobType"] == "DAG")
        .count();
    assert_eq!(dag_starts, 1, "one exported run");
    let declared = |events: &[Value], task: &str| -> Vec<Value> {
        events
            .iter()
            .filter(|e| {
                e.get("eventType").is_none()
                    && e["job"]["name"]
                        .as_str()
                        .is_some_and(|n| n.ends_with(&format!(".{task}")))
            })
            .cloned()
            .collect()
    };
    let [clean] = declared(&emitted, "clean").try_into().unwrap();
    let code = &clean["job"]["facets"]["sourceCode"];
    assert_eq!(code["language"], "python");
    assert!(
        code["sourceCode"]
            .as_str()
            .unwrap()
            .starts_with("@task(retry="),
        "{code}"
    );
    assert!(
        declared(&lineage(&snapshot, Options::default()), "clean")[0]["job"]["facets"]
            .get("sourceCode")
            .is_none()
    );
    // One run of a flow without source hides its plan revision's source.
    snapshot.flows.push(flow_document(
        "etl.orders",
        &[("source-in-exports", json!(false))],
    ));
    let hidden = lineage(
        &snapshot,
        Options {
            source: true,
            ..Options::default()
        },
    );
    assert!(
        declared(&hidden, "clean")[0]["job"]["facets"]
            .get("sourceCode")
            .is_none()
    );
    let hidden = engine_source::export(&snapshot, "sqlite", true).unwrap();
    assert!(hidden.facts.tasks.iter().all(|t| t.source.is_none()));
}
