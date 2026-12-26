use super::*;
use flow_model::native_task::{
    Completion, Deployment, Invocation, InvocationId, LossPolicy, OutcomeStatus, TaskCommands,
};
use flow_store::native_task::{
    CatalogWorkspaceAttempt, CatalogWorkspaceCheck, CatalogWorkspaceEvaluation,
    CatalogWorkspaceHold, CatalogWorkspaceInvocation, CatalogWorkspaceLifecycle,
    CatalogWorkspacePartition, CatalogWorkspacePlanBudgets, CatalogWorkspaceReceipt,
    CatalogWorkspaceTrigger, CatalogWorkspaceWorker,
};

mod declared;
mod engine;

struct Scratch(PathBuf);
impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn scratch(prefix: &str) -> Scratch {
    let mut nonce = [0; 16];
    File::open("/dev/urandom")
        .unwrap()
        .read_exact(&mut nonce)
        .unwrap();
    let root = std::env::temp_dir().join(format!("{prefix}-{}", identity::hex(&nonce)));
    fs::create_dir(&root).unwrap();
    Scratch(root)
}

fn id(run: &str, task: &str) -> InvocationId {
    InvocationId {
        run: run.into(),
        revision: "rev".into(),
        task: task.into(),
    }
}

const NS: &str = "workspace:r128:71d70f8ac2ce4b4fb6d5943e26407912";
const DAY: i64 = 86_400_000;
/// Cut instant of the synthetic sources: 2026-12-01T00:00:00Z.
const CUT: i64 = 1_796_083_200_000;

/// One synthetic invocation: native state, attempts (state, lifecycle) and
/// the accepted outcome, if any.
struct Work {
    id: InvocationId,
    state: WorkspaceInvocationState,
    predecessors: Vec<String>,
    attempts: Vec<(WorkspaceAttemptState, CatalogWorkspaceLifecycle)>,
    accepted: Option<bool>,
    submitted: Option<i64>,
}

fn work(run: &str, task: &str, accepted: Option<bool>) -> Work {
    let (state, attempts) = match accepted {
        Some(_) => (
            WorkspaceInvocationState::Accepted,
            vec![(WorkspaceAttemptState::Accepted, timed(CUT - DAY))],
        ),
        None => (WorkspaceInvocationState::Ready, Vec::new()),
    };
    Work {
        id: id(run, task),
        state,
        predecessors: Vec::new(),
        attempts,
        accepted,
        submitted: Some(CUT - DAY),
    }
}

fn timed(start: i64) -> CatalogWorkspaceLifecycle {
    CatalogWorkspaceLifecycle {
        ready_at_ms: Some(start),
        claimed_at_ms: Some(start + 1_000),
        ended_at_ms: Some(start + 61_000),
        worker_started_at_ms: Some(start + 1_500),
        worker_finished_at_ms: Some(start + 60_500),
        renewals: Some(0),
        ended_as: Some("accepted".into()),
        reported: Some(true),
        ..Default::default()
    }
}

fn source(incarnation: &str, mut items: Vec<Work>) -> CatalogWorkspaceSource {
    items.sort_by(|a, b| a.id.cmp(&b.id));
    let worker = format!("worker-{incarnation}");
    let mut s = CatalogWorkspaceSource {
        deployment: Deployment {
            namespace: NS.into(),
            incarnation: incarnation.into(),
        },
        backend: "sqlite",
        captured_at_ms: CUT as u64,
        lifecycle: true,
        workers: vec![CatalogWorkspaceWorker {
            incarnation: worker.clone(),
            logical_id: "worker".into(),
            host: Some("host-a".into()),
            slot: Some(0),
            slots: Some(4),
            registered_at_ms: Some(CUT - 2 * DAY),
        }],
        invocations: Vec::new(),
        attempts: Vec::new(),
        receipts: Vec::new(),
        partitions: Vec::new(),
        checks: Vec::new(),
        edges: Vec::new(),
        data_bindings: "not_retained",
        holds: Vec::new(),
        triggers: Vec::new(),
        trigger_runs: BTreeMap::new(),
        plan_budgets: Vec::new(),
        structures: Vec::new(),
        run_flows: BTreeMap::new(),
        facts: Default::default(),
    };
    for (n, w) in items.into_iter().enumerate() {
        let epoch = w.attempts.len() as i64;
        for (k, (state, lifecycle)) in w.attempts.iter().enumerate() {
            s.attempts.push(CatalogWorkspaceAttempt {
                id: format!("attempt-{}-{}-{}", w.id.run, w.id.task, k + 1),
                invocation: n,
                epoch: k as i64 + 1,
                worker: worker.clone(),
                state: *state,
                retry_failed_at_ms: None,
                retry_eligible_at_ms: None,
                lifecycle: lifecycle.clone(),
            });
        }
        if let Some(ok) = w.accepted {
            s.receipts.push(CatalogWorkspaceReceipt {
                invocation: w.id.clone(),
                attempt: format!("attempt-{}-{}-{}", w.id.run, w.id.task, epoch),
                epoch,
                commit: format!("commit-{}-{}", w.id.run, w.id.task),
                outcome: identity::blob_digest(w.id.task.as_bytes()),
                succeeded: ok,
                worker: worker.clone(),
                cutoff_accepted_at_ms: None,
            });
        }
        s.invocations.push(CatalogWorkspaceInvocation {
            definition: identity::blob_digest(w.id.task.as_bytes()),
            id: w.id,
            state: w.state,
            epoch,
            predecessors: w.predecessors,
            retry_max: None,
            submitted_at_ms: w.submitted,
        });
    }
    assert!(
        s.validate(),
        "synthetic source must satisfy the reader contract"
    );
    s
}

fn output(
    run: &str,
    task: &str,
    asset: Option<&str>,
    key: Option<&str>,
    n: u8,
) -> CatalogWorkspacePartition {
    CatalogWorkspacePartition {
        asset: asset.map(Into::into),
        partition: key.map(Into::into),
        kind: WorkspaceOutputKind::Materialized,
        materialization: format!("materialization:{}", identity::blob_digest(&[n])),
        commit: format!("commit-{run}-{task}"),
        binding: format!("asset_binding:{}", identity::blob_digest(&[n, 1])),
        coordinate: format!("asset_coordinate:{}", identity::blob_digest(&[n, 2])),
        producer: id(run, task),
        version: Some(identity::blob_digest(&[n, 3])),
        bytes: Some(u64::from(n) * 10),
        calendar_contract: key.map(|_| "contract:sha256:cal".into()),
    }
}

fn edge(run: &str, consumer: &str, input: &str, upstream: &str) -> CatalogWorkspaceEdge {
    CatalogWorkspaceEdge {
        consumer: id(run, consumer),
        consumer_commit: format!("commit-{run}-{consumer}"),
        input: Some(input.into()),
        upstream: id(run, upstream),
        upstream_commit: format!("commit-{run}-{upstream}"),
    }
}

/// Two dedicated sources that both use the stock run ID: a partitioned
/// window publication and a three-hop materialization chain with checks,
/// holds and a schedule.
fn sources() -> Vec<CatalogWorkspaceSource> {
    let mut window = source(
        "bbbb",
        ["early", "late", "total"]
            .map(|t| work("local-preview-v1", t, Some(true)))
            .into(),
    );
    window.partitions = vec![
        output(
            "local-preview-v1",
            "total",
            Some("daily:total"),
            Some("civil-day:1"),
            1,
        ),
        output(
            "local-preview-v1",
            "total",
            Some("daily:total"),
            Some("civil-day:2"),
            2,
        ),
        output("local-preview-v1", "total", Some("summary:total"), None, 3),
    ];
    window.edges = vec![
        edge("local-preview-v1", "total", "early", "early"),
        edge("local-preview-v1", "total", "late", "late"),
    ];
    window.data_bindings = "mapped_window_sink";
    let mut items: Vec<Work> = ["raw", "prepare", "totals"]
        .map(|t| work("local-materialization-v1", t, Some(true)))
        .into();
    items.push(work("local-preview-v1", "early", Some(false)));
    let mut chain = source("aaaa", items);
    chain.partitions = vec![
        output(
            "local-materialization-v1",
            "totals",
            Some("sales:totals"),
            None,
            4,
        ),
        output("local-materialization-v1", "totals", None, None, 5),
    ];
    chain.checks = vec![CatalogWorkspaceCheck {
        commit: "commit-local-materialization-v1-totals".into(),
        evaluator: id("local-materialization-v1", "totals"),
        contract: "contract:sha256:positive".into(),
        materialization: chain.partitions[0].materialization.clone(),
        verdict: "fail",
        name: None,
        severity: None,
    }];
    chain.edges = vec![
        edge("local-materialization-v1", "prepare", "record", "raw"),
        edge("local-materialization-v1", "totals", "amount", "prepare"),
    ];
    chain.data_bindings = "materialization_dag";
    chain.holds = vec![CatalogWorkspaceHold {
        generation: 7,
        invocation: id("local-preview-v1", "early"),
        attempt: "attempt-local-preview-v1-early-1".into(),
        reason: "accepted_failure",
        release: None,
        writes: vec![
            ("asset".into(), "sales:totals".into(), String::new()),
            (
                "asset".into(),
                "asset_key:sha256:native".into(),
                "east".into(),
            ),
        ],
    }];
    chain.triggers = vec![CatalogWorkspaceTrigger {
        key: "nightly".into(),
        kind: Some("schedule"),
        target_task: Some("raw".into()),
        evaluations: vec![CatalogWorkspaceEvaluation {
            id: "evaluation-1".into(),
            revision: 1,
            requests: vec![("day-1".into(), Some("local-materialization-v1".into()))],
        }],
    }];
    chain
        .trigger_runs
        .insert("local-materialization-v1".into(), "nightly".into());
    vec![window, chain]
}

/// Make every same-pack cursor `{"body": n}` in `value` absolute.
fn absolute(value: &mut Value, sha: &str, size: u64) {
    match value {
        Value::Object(fields) if fields.len() == 1 && fields.contains_key("body") => {
            let body = fields["body"].clone();
            *value = json!({"pack":sha,"size":size,"body":body});
        }
        Value::Object(fields) => fields.values_mut().for_each(|v| absolute(v, sha, size)),
        Value::Array(items) => items.iter_mut().for_each(|v| absolute(v, sha, size)),
        _ => {}
    }
}

/// The body an absolute cursor names, read from its verified pack, with
/// its same-pack cursors made absolute (as the static reader does).
fn file(projection: &Projection, reference: &Value) -> Value {
    let fields = reference.as_object().expect("cursor");
    assert_eq!(fields.len(), 3, "absolute cursor {reference}");
    let sha = reference["pack"].as_str().unwrap();
    let bytes = projection.packs.get(sha).expect("sealed pack");
    assert!(bytes.len() <= flow_inspect::catalog::MAX_READ_PACK_BYTES);
    assert_eq!(reference["size"].as_u64().unwrap(), bytes.len() as u64);
    assert_eq!(identity::hex(&identity::sha256_bytes(bytes)), sha);
    let pack: Value = serde_json::from_slice(bytes).unwrap();
    let generation = &projection.root["generation"];
    assert_eq!(pack["schema"], "rustflow.read/2");
    assert_eq!(&pack["generation"], generation);
    assert_eq!(pack["kind"], "pack");
    let mut body = pack["bodies"][reference["body"].as_u64().unwrap() as usize].clone();
    assert!(serde_json::to_vec(&body).unwrap().len() <= flow_inspect::catalog::MAX_READ_FILE_BYTES);
    assert_eq!(body["schema"], "rustflow.read/2");
    assert_eq!(&body["generation"], generation);
    absolute(&mut body, sha, bytes.len() as u64);
    body
}

/// Every invocation (or attempt) of every exported run, through the runs.
fn members(projection: &Projection, relation: &str) -> Vec<Value> {
    collection(projection, "runs")
        .iter()
        .flat_map(|run| listing(projection, &run["links"][relation]))
        .collect()
}

/// Every record of a paged listing, following opaque `next` references.
fn listing(projection: &Projection, first: &Value) -> Vec<Value> {
    let mut out = Vec::new();
    let mut next = first.clone();
    let mut number = 0;
    while !next.is_null() {
        let page = file(projection, &next);
        number += 1;
        assert_eq!(page["page"]["number"], number);
        out.extend(page["data"].as_array().unwrap().iter().cloned());
        assert_eq!(
            page["page"]["count"],
            page["data"].as_array().unwrap().len()
        );
        next = page["page"]["next"].clone();
    }
    out
}

/// Every resource whose index key starts with `prefix` (descending into a
/// second index level when present), as `(ref, resource data)`.
fn lookup_prefix(projection: &Projection, collection: &str, prefix: &str) -> Vec<(Value, Value)> {
    let mut out = Vec::new();
    let mut ranges: Vec<Value> = projection.root["data"]["derived"]["id_index"][collection]
        .as_array()
        .unwrap()
        .clone();
    while let Some(range) = ranges.pop() {
        let (first, last) = (
            range["first"].as_str().unwrap(),
            range["last"].as_str().unwrap(),
        );
        if !(first <= format!("{prefix}\u{10ffff}").as_str() && last >= prefix) {
            continue;
        }
        let shard = file(projection, &range["ref"]);
        match shard["name"].as_str().unwrap() {
            "id_index_ranges" => ranges.extend(shard["data"].as_array().unwrap().iter().cloned()),
            "id_index" => {
                for row in shard["data"].as_array().unwrap() {
                    if row["key"].as_str().unwrap().starts_with(prefix) {
                        let resource = file(projection, &row["resource"]);
                        assert_eq!(resource["kind"], "resource");
                        assert_eq!(index_key(&row["ref"]), row["key"].as_str().unwrap());
                        out.push((row["ref"].clone(), resource["data"].clone()));
                    }
                }
            }
            other => panic!("unexpected index file {other}"),
        }
    }
    out
}

fn get(projection: &Projection, collection: &str, reference: &Value) -> Value {
    if reference["type"] == "invocation" {
        // Through the run: invocations have no index of their own.
        let run = get(
            projection,
            "runs",
            &json!({"type":"run","id":reference["run"],"deployment":reference["deployment"]}),
        );
        let found: Vec<_> = listing(projection, &run["links"]["invocations"])
            .into_iter()
            .filter(|i| i["revision"] == reference["revision"] && i["task"] == reference["task"])
            .collect();
        assert_eq!(found.len(), 1, "{reference} listed once by its run");
        return found[0].clone();
    }
    let key = index_key(reference);
    let hits = lookup_prefix(projection, collection, &key);
    let found: Vec<_> = hits.into_iter().filter(|(r, _)| r == reference).collect();
    assert_eq!(found.len(), 1, "{reference} indexed exactly once");
    found[0].1.clone()
}

fn collection(projection: &Projection, name: &str) -> Vec<Value> {
    let entry = &projection.root["data"]["collections"][name];
    let rows = listing(projection, &entry["first"]);
    assert_eq!(rows.len() as u64, entry["total"].as_u64().unwrap());
    rows
}

fn rollup(projection: &Projection, name: &str) -> Vec<Value> {
    let entry = &projection.root["data"]["derived"]["rollups"][name];
    let mut out = Vec::new();
    let mut next = entry["first"].clone();
    while !next.is_null() {
        let page = file(projection, &next);
        assert_eq!(page["kind"], "derived");
        assert_eq!(page["name"], name);
        out.extend(page["data"].as_array().unwrap().iter().cloned());
        next = page["page"]["next"].clone();
    }
    assert_eq!(out.len() as u64, entry["total"].as_u64().unwrap());
    out
}

#[test]
fn one_generation_projects_every_collection_and_hops_across_sources() {
    let projection = project("g1", sources()).unwrap();
    let root = &projection.root;
    assert_eq!(root["schema"], "rustflow.read/2");
    assert_eq!(root["data"]["format"]["version"], "2.3");
    // Anchored at the newest recorded instant (an attempt's end), not at
    // the capture clock.
    assert_eq!(root["data"]["window"]["to"], "2026-11-30T00:01:01.000Z");
    assert_eq!(root["data"]["window"]["from"], "2026-11-16T00:01:01.000Z");
    assert_eq!(root["data"]["window"]["anchor"], "newest_recorded");
    // The same stock run ID in two databases remains two runs, told apart by
    // the deployment in their refs, and keyed uniquely in the index.
    let runs: Vec<_> = collection(&projection, "runs")
        .iter()
        .map(|r| (r["deployment"]["id"].clone(), r["id"].clone()))
        .collect();
    assert_eq!(runs.len(), 3);
    let same = lookup_prefix(&projection, "runs", "local-preview-v1/");
    let mut deployments: Vec<_> = same.iter().map(|(r, _)| r["deployment"].clone()).collect();
    deployments.sort_by(|a, b| a.as_str().cmp(&b.as_str()));
    assert_eq!(deployments, [json!("aaaa"), json!("bbbb")]);
    for name in [
        "deployments",
        "tasks",
        "workers",
        "assets",
        "materializations",
        "coverage_records",
        "check_results",
        "recovery_holds",
        "automations",
        "automation_evaluations",
        "lineage_edges",
    ] {
        assert!(
            root["data"]["collections"][name]["first"].is_object(),
            "{name}"
        );
    }
    // Invocations and attempts are reached through their runs.
    for name in ["invocations", "attempts"] {
        assert!(root["data"]["collections"][name].is_null(), "{name}");
        assert!(
            root["data"]["derived"]["id_index"][name].is_null(),
            "{name}"
        );
    }
    assert_eq!(members(&projection, "invocations").len(), 7);
    assert_eq!(members(&projection, "attempts").len(), 7);
    assert_eq!(collection(&projection, "deployments").len(), 2);
    // Every attempt names its worker; the worker resource carries its
    // registration, host and capacity.
    for attempt in members(&projection, "attempts") {
        assert_eq!(attempt["worker"]["type"], "worker");
        assert_eq!(attempt["queue_wait_ms"], 1000);
        assert_eq!(attempt["duration_ms"], 59_000);
        // Worker-clock values stay marked as worker-reported.
        assert_eq!(attempt["clocks"]["start"], "worker_reported");
        assert_eq!(attempt["clocks"]["duration"], "worker_reported");
        assert_eq!(attempt["worker_started_at"], attempt["started_at"]);
        assert_eq!(attempt["ended_as"], "accepted");
    }
    let worker = get(
        &projection,
        "workers",
        &json!({"type":"worker","id":"worker-aaaa","deployment":"aaaa"}),
    );
    assert_eq!(worker["capacity"], json!({"slots":4}));
    assert_eq!(worker["registered_at"], "2026-11-29T00:00:00.000Z");
    // The deployment resource is reachable and links its runs.
    let deployment = get(
        &projection,
        "deployments",
        &json!({"type":"deployment","id":"aaaa"}),
    );
    assert_eq!(listing(&projection, &deployment["links"]["runs"]).len(), 2);

    // Runs carry trigger, status and instants; invocations their status.
    let nightly = get(
        &projection,
        "runs",
        &json!({"type":"run","id":"local-materialization-v1","deployment":"aaaa"}),
    );
    assert_eq!(nightly["status"], "succeeded");
    assert_eq!(nightly["trigger"]["kind"], "schedule");
    assert_eq!(nightly["trigger"]["source"]["id"], "nightly");
    assert_eq!(nightly["created_at"], "2026-11-30T00:00:00.000Z");
    assert_eq!(nightly["duration_ms"], 60_000);
    let members = listing(&projection, &nightly["links"]["invocations"]);
    assert_eq!(members.len(), 3);
    let failed = get(
        &projection,
        "runs",
        &json!({"type":"run","id":"local-preview-v1","deployment":"aaaa"}),
    );
    assert_eq!(failed["status"], "failed");

    // Partitions are native keys plus a dimension definition on the asset.
    let daily = get(
        &projection,
        "assets",
        &json!({"type":"asset","id":"daily:total"}),
    );
    assert_eq!(
        daily["partitioning"],
        json!({"dimensions":[{"name":"civil_day","kind":"civil_day",
            "calendar_contract":"contract:sha256:cal"}]})
    );
    let partitions = listing(&projection, &daily["links"]["partitions"]);
    assert_eq!(
        partitions
            .iter()
            .map(|p| p["key"].clone())
            .collect::<Vec<_>>(),
        [json!("civil-day:2"), json!("civil-day:1")]
    );
    let mats = listing(&projection, &daily["links"]["materializations"]);
    assert!(
        mats.iter()
            .all(|m| m["version"].is_string() && m["accepted_at"].is_string())
    );
    // The asset summary carries the head of every relation and the status,
    // so the asset page needs the index leaf, the asset and the summary.
    let summary = file(&projection, &daily["summary"]);
    assert_eq!(summary["name"], "asset_summary");
    assert_eq!(
        summary["data"]["relations"]["partitions"]["rows"],
        json!(partitions)
    );
    assert_eq!(summary["data"]["relations"]["partitions"]["complete"], true);
    assert_eq!(summary["data"]["status"]["health"], "healthy");
    // The held, failing-check asset is worst first in the status rollup.
    let status = rollup(&projection, "asset_status");
    assert_eq!(status[0]["asset"]["id"], "sales:totals");
    assert_eq!(status[0]["health"], "held");
    // An unnamed output keeps its native binding ID and no fabricated key.
    let assets = collection(&projection, "assets");
    assert!(
        assets[0]["id"]
            .as_str()
            .unwrap()
            .starts_with("asset_binding:sha256:")
    );
    assert_eq!(assets[0]["key"], Value::Null);

    // Checks, holds and automations are canonical collections.
    let checks = collection(&projection, "check_results");
    assert_eq!(checks.len(), 1);
    assert_eq!(checks[0]["outcome"], "failed");
    let holds = collection(&projection, "recovery_holds");
    assert_eq!(holds[0]["state"], "open");
    assert_eq!(holds[0]["reason"], "accepted_failure");
    assert_eq!(holds[0]["scope"]["asset"]["id"], "sales:totals");
    // A scope naming no exported asset keeps its native name, and never
    // creates an asset.
    assert_eq!(
        holds[0]["scopes"][1]["asset_key"],
        "asset_key:sha256:native"
    );
    assert_eq!(holds[0]["scopes"][1]["partition_key"], "east");
    assert_eq!(collection(&projection, "assets").len(), 4);
    let automations = collection(&projection, "automations");
    assert_eq!(automations[0]["kind"], "schedule");
    assert_eq!(automations[0]["target"]["id"], "raw");
    assert_eq!(
        collection(&projection, "automation_evaluations")[0]["result"],
        "requested"
    );

    // Execution lineage hops across tasks of one source.
    let invocation = get(
        &projection,
        "invocations",
        &json!({"type":"invocation","deployment":"aaaa","run":"local-materialization-v1",
            "revision":"rev","task":"totals"}),
    );
    let inputs = listing(&projection, &invocation["links"]["inputs"]);
    assert_eq!(inputs[0]["from"]["task"], "prepare");
    // The producer lists the same edge as its impact.
    let producer = get(
        &projection,
        "invocations",
        &json!({"type":"invocation","deployment":"aaaa","run":"local-materialization-v1",
            "revision":"rev","task":"prepare"}),
    );
    let consumers = listing(&projection, &producer["links"]["consumers"]);
    assert_eq!(consumers, inputs);
    assert_eq!(producer["counts"]["consumers"], 1);
    assert!(invocation["links"].get("consumers").is_none());
    assert_eq!(invocation["counts"]["consumers"], 0);
    assert_eq!(invocation["accepted_attempt"]["type"], "attempt");
    let task = get(
        &projection,
        "tasks",
        &json!({"type":"task","id":"totals","deployment":"aaaa"}),
    );
    assert_eq!(task["definitions"].as_array().unwrap().len(), 1);
    assert_eq!(listing(&projection, &task["links"]["attempts"]).len(), 1);
    // Search finds assets and tasks by name parts; rollups are derived.
    let search = &root["data"]["derived"]["search"]["shards"];
    let shard = search
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["prefix"] == "to")
        .unwrap();
    let docs = file(&projection, &shard["ref"]);
    assert!(
        docs["data"]
            .as_array()
            .unwrap()
            .iter()
            .any(|d| d["title"] == "totals")
    );
    // Exported runs are searchable by their whole ID, in every deployment.
    let shard = search
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["prefix"] == "lo")
        .unwrap();
    let docs = file(&projection, &shard["ref"]);
    let runs = docs["data"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|d| d["ref"]["type"] == "run" && d["title"] == "local-preview-v1")
        .count();
    assert_eq!(runs, 2);
    assert_eq!(rollup(&projection, "task_daily").len(), 7);
    assert!(!rollup(&projection, "worker_hourly").is_empty());
    assert_eq!(rollup(&projection, "open_work").len(), 0);
    assert_eq!(rollup(&projection, "run_daily").len(), 2);
}

#[test]
fn native_states_map_once_to_the_public_lifecycle() {
    let mut retried = work("run", "retried", None);
    retried.attempts = vec![(WorkspaceAttemptState::RetryFailed, timed(CUT - DAY))];
    let mut running = work("run", "running", None);
    running.state = WorkspaceInvocationState::Claimed;
    running.attempts = vec![(WorkspaceAttemptState::Dispatch, timed(CUT - DAY))];
    let mut lost = work("run", "lost", None);
    lost.state = WorkspaceInvocationState::Held;
    lost.attempts = vec![(WorkspaceAttemptState::Expired, timed(CUT - DAY))];
    let mut after_failure = work("run", "after_failure", None);
    after_failure.predecessors = vec!["failed".into()];
    let mut after_success = work("run", "after_success", None);
    after_success.predecessors = vec!["ok".into()];
    let mut after_ready = work("run", "after_ready", None);
    after_ready.predecessors = vec!["after_success".into()];
    let mut cancelled = work("run", "cancelled", None);
    cancelled.state = WorkspaceInvocationState::Cancelled;
    let projection = project(
        "g1",
        vec![source(
            "aaaa",
            vec![
                work("run", "ok", Some(true)),
                work("run", "failed", Some(false)),
                retried,
                running,
                lost,
                after_failure,
                after_success,
                after_ready,
                cancelled,
            ],
        )],
    )
    .unwrap();
    let status: BTreeMap<String, String> = members(&projection, "invocations")
        .iter()
        .map(|i| {
            (
                i["task"].as_str().unwrap().to_owned(),
                i["status"].as_str().unwrap().to_owned(),
            )
        })
        .collect();
    let expect = [
        ("after_failure", "upstream_failed"),
        ("after_ready", "waiting"),
        ("after_success", "ready"),
        ("cancelled", "cancelled"),
        ("failed", "failed"),
        ("lost", "blocked"),
        ("ok", "succeeded"),
        ("retried", "retry_waiting"),
        ("running", "running"),
    ];
    assert_eq!(
        status,
        expect
            .iter()
            .map(|(a, b)| ((*a).to_owned(), (*b).to_owned()))
            .collect()
    );
    let attempts: BTreeMap<String, String> = members(&projection, "attempts")
        .iter()
        .map(|a| {
            (
                a["invocation"]["task"].as_str().unwrap().to_owned(),
                a["status"].as_str().unwrap().to_owned(),
            )
        })
        .collect();
    assert_eq!(attempts["lost"], "unknown_effects");
    assert_eq!(attempts["retried"], "failed");
    assert_eq!(attempts["running"], "running");
    assert_eq!(attempts["failed"], "failed");
    // A run with running work is running; open work lists it.
    assert_eq!(collection(&projection, "runs")[0]["status"], "running");
    let open = rollup(&projection, "open_work");
    assert_eq!(open.len(), 1);
    assert_eq!(open[0]["invocation"]["task"], "running");
    // A native state the projector does not know refuses, never guesses.
    assert!(attempt_status(WorkspaceAttemptState::Accepted, None).is_err());
}

#[test]
fn the_run_window_keeps_recent_and_unknown_runs_and_every_asset() {
    let mut old = work("old", "task", Some(true));
    old.submitted = Some(CUT - 20 * DAY);
    let mut unknown = work("unknown", "task", Some(true));
    unknown.submitted = None;
    let mut s = source(
        "aaaa",
        vec![old, unknown, work("recent", "task", Some(true))],
    );
    s.partitions = vec![output("old", "task", Some("kept"), None, 1)];
    let projection = project("g1", vec![s]).unwrap();
    let mut runs: Vec<_> = collection(&projection, "runs")
        .iter()
        .map(|r| r["id"].as_str().unwrap().to_owned())
        .collect();
    runs.sort();
    assert_eq!(runs, ["recent", "unknown"]);
    // The run outside the window is indexed as outside it, never missing,
    // and has no relations.
    let old_run = lookup_prefix(&projection, "runs", "old/");
    assert_eq!(old_run.len(), 1);
    assert_eq!(old_run[0].1["coverage"], "outside_window");
    assert_eq!(old_run[0].1["status"], "succeeded");
    assert!(old_run[0].1.get("links").is_none());
    let window = &projection.root["data"]["window"];
    assert_eq!(
        (window["runs"].as_u64(), window["runs_in_window"].as_u64()),
        (Some(3), Some(2))
    );
    // Assets and their materializations are always complete.
    assert_eq!(collection(&projection, "materializations").len(), 1);
    assert_eq!(collection(&projection, "assets").len(), 1);
    let cut = &projection.root["data"]["cut"]["sources"][0]["counts"];
    assert_eq!(cut["runs"], 3);
    assert_eq!(cut["runs_in_window"], 2);
}

#[test]
fn chains_split_by_bytes_and_seal_exact_next_references() {
    let mut files = Files::memory("g1");
    let wide = "x".repeat(50_000);
    let first = files
        .chain("page", &[("collection", json!("wide"))], 30, 500, |i| {
            Ok(json!({"type":"run","id":format!("r{i:02}"),"pad":wide}))
        })
        .unwrap();
    let root = files.finish_value(&json!({"first":cursor(first)})).unwrap();
    let first = serde_json::from_slice::<Value>(&root).unwrap()["first"].clone();
    let projection = Projection {
        root: json!({"generation":"g1"}),
        packs: files.into_packs().unwrap().into_iter().collect(),
        files: 0,
        bytes: 0,
    };
    let rows = listing(&projection, &first);
    assert_eq!(rows.len(), 30);
    assert_eq!(rows[29]["id"], "r29");
    // Under the page target, so several pages (bodies), and a 1 MiB pack
    // holds at most about five of them; never one over the bound.
    let bodies: usize = projection
        .packs
        .values()
        .map(|p| {
            serde_json::from_slice::<Value>(p).unwrap()["bodies"]
                .as_array()
                .unwrap()
                .len()
        })
        .sum();
    assert!(bodies >= 5, "{bodies} pages");
    assert!(
        projection.packs.len() >= 2,
        "{} packs",
        projection.packs.len()
    );
    // A row that alone exceeds the page target refuses the whole chain.
    let mut files = Files::memory("g1");
    let huge = "x".repeat(300_000);
    assert!(
        files
            .chain("page", &[("collection", json!("wide"))], 1, 500, |_| Ok(
                json!({"pad":huge})
            ))
            .is_err()
    );
    // An empty listing is one empty page.
    let mut files = Files::memory("g1");
    let empty = files
        .page_rows(&[("collection", json!("none"))], &[], 500)
        .unwrap();
    let root = files.finish_value(&json!({"first":cursor(empty)})).unwrap();
    let empty = serde_json::from_slice::<Value>(&root).unwrap()["first"].clone();
    let projection = Projection {
        root: json!({"generation":"g1"}),
        packs: files.into_packs().unwrap().into_iter().collect(),
        files: 0,
        bytes: 0,
    };
    assert!(listing(&projection, &empty).is_empty());
}

#[test]
fn a_run_reads_from_one_pack_and_cursors_name_earlier_bodies() {
    let projection = project("g1", sources()).unwrap();
    let run = get(
        &projection,
        "runs",
        &json!({"type":"run","id":"local-materialization-v1","deployment":"aaaa"}),
    );
    let index = &projection.root["data"]["derived"]["id_index"]["runs"];
    let leaf = file(&projection, &index[0]["ref"]);
    let row = leaf["data"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["key"] == "local-materialization-v1/aaaa")
        .unwrap()
        .clone();
    // The run, its relation pages and every invocation's relations share
    // the run's pack: stored as same-pack cursors, made absolute on read.
    let pack = row["resource"]["pack"].clone();
    for relation in ["invocations", "attempts"] {
        assert_eq!(run["links"][relation]["pack"], pack, "{relation}");
    }
    for invocation in listing(&projection, &run["links"]["invocations"]) {
        for link in invocation["links"].as_object().unwrap().values() {
            assert_eq!(link["pack"], pack);
        }
    }
    let raw: Value = serde_json::from_slice(&projection.packs[pack.as_str().unwrap()]).unwrap();
    let stored = &raw["bodies"][row["resource"]["body"].as_u64().unwrap() as usize];
    assert_eq!(
        stored["data"]["links"]["invocations"]
            .as_object()
            .unwrap()
            .len(),
        1
    );
    // Packs are bounded and compressed on disk; the projection counts them.
    assert!(projection.files >= 2 && projection.bytes > 0);
    // A cursor to a body not yet written is refused.
    let mut files = Files::memory("g1");
    let first = files.resource(&json!({"type":"run"})).unwrap();
    assert!(files.resource(&json!({"next":cursor(first)})).is_ok());
    let ahead = json!({"$ref":[0, 9]});
    assert!(files.resource(&json!({"next":ahead})).is_err());
    assert!(files.resource(&json!({"next":{"$ref":[7, 0]}})).is_err());
}

#[test]
fn a_maximum_plan_run_exports_and_finds_each_invocation_through_its_pages() {
    // One run of MAX_PLAN_TASKS (100,000) tasks, one attempt each: no
    // refusal, and an invocation is one page-range read and one page.
    let tasks = flow_model::preview_submission::MAX_PLAN_TASKS;
    let items: Vec<Work> = (0..tasks)
        .map(|t| work("big", &format!("task_{t:06}"), Some(true)))
        .collect();
    let mut s = source("aaaa", items);
    s.plan_budgets = vec![CatalogWorkspacePlanBudgets {
        run: "big".into(),
        revision: s.invocations[0].id.revision.clone(),
        task_ms: 1000,
        exchange_ms: 2000,
        staging_ms: 3000,
    }];
    let projection = project("g1", vec![s]).unwrap();
    let run = get(
        &projection,
        "runs",
        &json!({"type":"run","id":"big","deployment":"aaaa"}),
    );
    assert_eq!(run["counts"]["invocations"], tasks);
    assert_eq!(run["plan_budgets"]["task_ms"], 1000);
    let ranges = file(&projection, &run["links"]["invocation_pages"]);
    let ranges = ranges["data"].as_array().unwrap();
    assert!(ranges.len() >= tasks / RELATION_ROWS);
    let want = "task_077777";
    let hit = ranges
        .iter()
        .find(|r| {
            r["first"]["task"].as_str().unwrap() <= want
                && want <= r["last"]["task"].as_str().unwrap()
        })
        .unwrap();
    let page = file(&projection, &hit["ref"]);
    assert!(
        page["data"]
            .as_array()
            .unwrap()
            .iter()
            .any(|i| i["task"] == want)
    );
    // A run of one page lists no ranges.
    let small = project("g1", sources()).unwrap();
    let one = get(
        &small,
        "runs",
        &json!({"type":"run","id":"local-materialization-v1","deployment":"aaaa"}),
    );
    assert!(one["links"].get("invocation_pages").is_none());
    assert!(one["plan_budgets"].is_null());
}

#[test]
fn id_indexes_are_unique_and_two_level_at_scale() {
    let mut files = Files::memory("g1");
    let run = files.resource(&json!({"type":"run"})).unwrap();
    let rows = |n: usize| {
        (0..n)
            .map(|i| IndexRow {
                key: format!("run-{i:06}/aaaa"),
                kind: "run",
                body: run,
            })
            .collect::<Vec<_>>()
    };
    // 100,000 runs: the root lists a bounded number of ranges.
    let ranges = files.id_index("runs", rows(100_000)).unwrap();
    assert!(ranges.len() <= 64, "{} root ranges", ranges.len());
    let root = files.finish_value(&json!(ranges)).unwrap();
    let ranges: Vec<Value> = serde_json::from_slice(&root).unwrap();
    let projection = Projection {
        root: json!({"generation":"g1"}),
        packs: files.into_packs().unwrap().into_iter().collect(),
        files: 0,
        bytes: 0,
    };
    let branch = file(&projection, &ranges[0]["ref"]);
    assert_eq!(branch["name"], "id_index_ranges");
    let leaf = file(&projection, &branch["data"][0]["ref"]);
    assert_eq!(leaf["name"], "id_index");
    assert_eq!(leaf["data"][0]["key"], "run-000000/aaaa");
    // The typed ref is rebuilt from the key; the resource is another pack's body.
    assert_eq!(
        leaf["data"][0]["ref"],
        json!({"type":"run","id":"run-000000","deployment":"aaaa"})
    );
    assert_eq!(
        file(&projection, &leaf["data"][0]["resource"])["data"]["type"],
        "run"
    );
    // Each leaf is its own small pack, so a point read stays small.
    assert_ne!(
        leaf["data"][0]["resource"]["pack"],
        branch["data"][0]["ref"]["pack"]
    );
    // A small collection keeps one level.
    let mut small = Files::memory("g1");
    small.resource(&json!({"type":"run"})).unwrap();
    assert_eq!(small.id_index("runs", rows(10)).unwrap().len(), 1);
    // A repeated key is refused, never piled into one unbounded shard.
    let mut duplicate = rows(3);
    duplicate[2].key = duplicate[1].key.clone();
    assert!(Files::memory("g1").id_index("runs", duplicate).is_err());
}

#[test]
fn contradictory_or_crossed_sources_refuse_the_whole_generation() {
    // Duplicate deployment.
    let mut twice = sources();
    twice[1].deployment.incarnation = "bbbb".into();
    assert!(project("g1", twice).is_err());
    // Another namespace.
    let mut other = sources();
    other[0].deployment.namespace = "workspace:other".into();
    assert!(project("g1", other).is_err());
    // An edge whose upstream is not an accepted success of the source.
    let mut crossed = sources();
    crossed[1]
        .edges
        .push(edge("local-materialization-v1", "totals", "x", "missing"));
    assert!(project("g1", crossed).is_err());
    // An output whose producer commit does not match its receipt.
    let mut forged = sources();
    forged[0].partitions[0].commit = "commit-other".into();
    assert!(project("g1", forged).is_err());
    // A receipt without its accepted attempt breaks the reader contract.
    let mut broken = sources();
    broken[0].receipts[0].attempt = "attempt-other".into();
    assert!(project("g1", broken).is_err());
    // An attempt by an unregistered worker.
    let mut stranger = sources();
    stranger[0].attempts[0].worker = "worker-unknown".into();
    assert!(project("g1", stranger).is_err());
    // Conflicting partitionings of one asset key.
    let mut mixed = sources();
    mixed[0].partitions[2].asset = Some("daily:total".into());
    assert!(project("g1", mixed).is_err());
    assert!(project("g1", Vec::new()).is_err());
}

fn accept(store: &mut SqliteTaskStore, worker: &str, run: &str, task: &str) {
    let invocation = Invocation {
        id: id(run, task),
        definition: identity::blob_digest(task.as_bytes()),
        inputs: identity::blob_digest(b"in"),
        output_contract: identity::blob_digest(b"out"),
        loss_policy: LossPolicy::Hold,
    };
    store.submit(&invocation).unwrap();
    let fence = store
        .claim(&invocation.id, worker, 60_000)
        .unwrap()
        .unwrap()
        .fence;
    store
        .complete(&Completion {
            fence,
            commit: format!("{run}-{task}"),
            status: OutcomeStatus::Succeeded,
            outcome: identity::blob_digest(task.as_bytes()),
        })
        .unwrap();
}

#[test]
fn interrupted_publication_keeps_the_previous_head_and_republication_switches() {
    let scratch = scratch("flow-catalog-workspace");
    let output = scratch.0.join("output");
    fs::create_dir(&output).unwrap();
    let mut dbs = Vec::new();
    for (name, runs) in [
        ("one", &["nightly", "adhoc"][..]),
        ("two", &["nightly"][..]),
    ] {
        let db = scratch.0.join(format!("{name}.sqlite"));
        let mut store = SqliteTaskStore::initialize(&db, "catalog-workspace").unwrap();
        let worker = store.register_worker("worker").unwrap();
        for run in runs {
            accept(&mut store, &worker, run, "extract");
        }
        dbs.push(db.into_os_string());
    }
    let mut args = vec![
        OsString::from("export-workspace-sqlite"),
        output.clone().into_os_string(),
    ];
    args.extend(dbs.iter().cloned());
    let first = execute(&args).unwrap();
    let head = fs::read(output.join("catalog-v1.json")).unwrap();
    let root: Value = serde_json::from_slice(&head).unwrap();
    assert_eq!(root["generation"], first["generation"]);
    assert_eq!(root["data"]["previous_generation"], Value::Null);
    assert!(root["data"]["published_at"].is_string());
    let sealed = root["data"]["cut"]["sources"].as_array().unwrap();
    assert_eq!(sealed.len(), 2);
    assert_eq!(
        sealed
            .iter()
            .map(|s| s["counts"]["runs"].as_u64().unwrap())
            .sum::<u64>(),
        3
    );
    let generations = || fs::read_dir(output.join("generations")).unwrap().count();
    assert_eq!(generations(), 1);

    // Interrupted while staging: the partial generation is removed, the
    // previous head is still served, and nothing needs repair.
    let generation = new_generation().unwrap();
    {
        let stage = ReadStage::open(&output, &generation).unwrap();
        let mut files = Files::staged(&generation, stage);
        files
            .resource(&json!({"type":"run","id":"partial"}))
            .unwrap();
        assert!(output.join("generations").join(&generation).is_dir());
    }
    assert!(!output.join("generations").join(&generation).exists());
    assert_eq!(fs::read(output.join("catalog-v1.json")).unwrap(), head);
    // A staged file damaged before the switch (same size, other bytes)
    // refuses the publication; the staged generation is removed.
    {
        let stage = ReadStage::open(&output, &generation).unwrap();
        let mut files = Files::staged(&generation, stage);
        let damaged = files
            .resource(&json!({"type":"run","id":"damaged"}))
            .unwrap();
        let root = files.finish_value(&cursor(damaged)).unwrap();
        let reference: Value = serde_json::from_slice(&root).unwrap();
        let path = output
            .join("generations")
            .join(&generation)
            .join("packs")
            .join(format!("{}.json.gz", reference["pack"].as_str().unwrap()));
        let bytes = files::inflate(&fs::read(&path).unwrap()).unwrap();
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        std::io::Write::write_all(
            &mut encoder,
            String::from_utf8(bytes)
                .unwrap()
                .replace("damaged", "dAmaged")
                .as_bytes(),
        )
        .unwrap();
        fs::write(&path, encoder.finish().unwrap()).unwrap();
        let stage = files.into_stage().unwrap();
        assert!(stage.finish(&root, &[]).is_err());
    }
    assert!(!output.join("generations").join(&generation).exists());
    assert_eq!(fs::read(output.join("catalog-v1.json")).unwrap(), head);
    // A projection refused after staging began leaves no generation either.
    let refused = {
        let mut sources = read_sources(&dbs, false).unwrap();
        sources[0].attempts[0].worker = "worker-unknown".into();
        let stage = ReadStage::open(&output, &generation).unwrap();
        select(sources).and_then(|selection| {
            project_into(
                &generation,
                selection,
                Files::staged(&generation, stage),
                None,
                None,
                false,
                Window::default(),
            )
        })
    };
    assert!(refused.is_err());
    assert_eq!(generations(), 1);
    assert_eq!(fs::read(output.join("catalog-v1.json")).unwrap(), head);

    // The same native evidence is the same generation: nothing is staged
    // and the head is untouched.
    let same = execute(&args).unwrap();
    assert_eq!(same["generation"], first["generation"]);
    assert_eq!(same["unchanged"], true);
    assert_eq!(same["cut"], first["cut"]);
    assert_eq!(fs::read(output.join("catalog-v1.json")).unwrap(), head);
    assert_eq!(generations(), 1);

    // New evidence is a new generation that links its predecessor.
    {
        let mut store = SqliteTaskStore::open(Path::new(&dbs[0])).unwrap();
        let worker = store.register_worker("worker").unwrap();
        accept(&mut store, &worker, "later", "extract");
    }
    let next = execute(&args).unwrap();
    assert_ne!(next["generation"], first["generation"]);
    assert_eq!(next["unchanged"], false);
    let root: Value =
        serde_json::from_slice(&fs::read(output.join("catalog-v1.json")).unwrap()).unwrap();
    assert_eq!(root["generation"], next["generation"]);
    assert_eq!(root["data"]["previous_generation"], first["generation"]);
    assert_ne!(root["data"]["cut"]["digest"], first["cut"]);
    // Every staged pack of the served generation is listed in the reply.
    let packs = output
        .join("generations")
        .join(next["generation"].as_str().unwrap())
        .join("packs");
    assert_eq!(
        fs::read_dir(&packs).unwrap().count() as u64,
        next["files"].as_u64().unwrap()
    );
    // The read-model web app is the whole frontend, byte for byte; the
    // legacy reader is not shipped.
    for (name, bytes) in super::super::ui_files::installed().unwrap().unwrap().app() {
        assert_eq!(fs::read(output.join(name)).unwrap(), bytes, "{name}");
    }
    for legacy in ["catalog.js", "source.js", "catalog.css", "app.html"] {
        assert!(!output.join(legacy).exists(), "{legacy}");
    }

    // Too many sources, a missing source, or a duplicated source refuse
    // before any staging.
    let before = generations();
    let mut many = args.clone();
    many.extend((0..MAX_SOURCES).map(|_| dbs[0].clone()));
    assert!(execute(&many).is_err());
    let mut missing = args.clone();
    missing.push(scratch.0.join("absent.sqlite").into_os_string());
    assert!(execute(&missing).is_err());
    let mut duplicated = args.clone();
    duplicated.push(dbs[0].clone());
    assert!(execute(&duplicated).is_err());
    assert_eq!(generations(), before);
}

/// Writes the synthetic two-source generation to `$WORKSPACE_EXPORT_DIR`
/// so `web/app/tools/validate.ts` can check it against the JSON Schema.
#[test]
#[ignore = "explicit schema fixture for web/app/tools/validate.ts"]
fn workspace_schema_fixture() {
    let output = PathBuf::from(std::env::var_os("WORKSPACE_EXPORT_DIR").unwrap());
    // One more source holds a run of several invocation pages, so the
    // fixture carries `invocation_pages`.
    let wide = (0..450)
        .map(|t| work("wide", &format!("task_{t:03}"), Some(true)))
        .collect();
    let mut all = sources();
    all.push(source("cccc", wide));
    publish(&output, all, &ExportOptions::default()).unwrap();
}

/// Beta-scale measurement (design §10): `$SCALE_RUNS` runs of ten
/// invocations with one attempt each, one materialization per run over
/// 5,000 assets and 200 workers, published to `$WORKSPACE_EXPORT_DIR`.
#[test]
#[ignore = "explicit scale measurement; run in release with a private scratch"]
fn workspace_scale_measurement() {
    let runs: usize = std::env::var("SCALE_RUNS").unwrap().parse().unwrap();
    let output = PathBuf::from(std::env::var_os("WORKSPACE_EXPORT_DIR").unwrap());
    let started = std::time::Instant::now();
    let mut items = Vec::with_capacity(runs * 10);
    for r in 0..runs {
        let run = format!("run-{r:07}");
        for t in 0..10 {
            let mut w = work(&run, &format!("task_{t:02}"), Some(t != 9 || r % 50 != 0));
            let at = CUT - (r as i64 * 12_000) % (13 * DAY);
            w.submitted = Some(at);
            w.attempts = vec![(
                WorkspaceAttemptState::Accepted,
                timed(at + t as i64 * 60_000),
            )];
            if t > 0 {
                w.predecessors = vec![format!("task_{:02}", t - 1)];
            }
            items.push(w);
        }
    }
    let mut s = source("aaaa", items);
    s.workers = (0..200)
        .map(|n| CatalogWorkspaceWorker {
            incarnation: format!("worker-{n:03}"),
            logical_id: format!("worker-{n:03}"),
            host: Some(format!("host-{}", n / 8)),
            slot: Some(n % 8),
            slots: Some(8),
            registered_at_ms: Some(CUT - 20 * DAY),
        })
        .collect();
    for (k, a) in s.attempts.iter_mut().enumerate() {
        a.worker = format!("worker-{:03}", k % 200);
    }
    for (k, r) in s.receipts.iter_mut().enumerate() {
        r.worker = format!("worker-{:03}", (k) % 200);
    }
    for r in 0..runs {
        let run = format!("run-{r:07}");
        let asset = format!("asset_{:04}.table", r % 5000);
        let day = format!("civil-day:{}", 1_700_000_000 + (r / 5000) * 86_400);
        let mut p = output_named(&run, "task_08", &asset, &day, r);
        p.calendar_contract = Some("contract:sha256:cal".into());
        s.partitions.push(p);
    }
    assert!(s.validate());
    let built = started.elapsed();
    // Publishing memory: peak resident memory above the built sources
    // (Linux /proc; the source is fully resident before publishing).
    let status = |key: &str| -> u64 {
        let text = fs::read_to_string("/proc/self/status").unwrap_or_default();
        text.lines()
            .find_map(|l| l.strip_prefix(key))
            .and_then(|v| v.trim().trim_end_matches(" kB").trim().parse().ok())
            .unwrap_or(0)
    };
    let sources_kib = status("VmRSS:");
    let reply = publish(&output, vec![s], &ExportOptions::default()).unwrap();
    let peak_kib = status("VmHWM:");
    eprintln!(
        "SCALE runs={runs} build_source={built:?} publish={:?} files={} bytes={} bodies={} uncompressed_bytes={} source_rss_kib={sources_kib} peak_rss_kib={peak_kib} publish_rss_above_sources_kib={}",
        started.elapsed() - built,
        reply["files"],
        reply["bytes"],
        reply["bodies"],
        reply["uncompressed_bytes"],
        peak_kib.saturating_sub(sources_kib)
    );
}

fn output_named(
    run: &str,
    task: &str,
    asset: &str,
    key: &str,
    n: usize,
) -> CatalogWorkspacePartition {
    let digest = identity::blob_digest(format!("{run}/{n}").as_bytes());
    CatalogWorkspacePartition {
        asset: Some(asset.into()),
        partition: Some(key.into()),
        kind: WorkspaceOutputKind::Materialized,
        materialization: format!("materialization:{digest}"),
        commit: format!("commit-{run}-{task}"),
        binding: format!("asset_binding:{digest}"),
        coordinate: format!("asset_coordinate:{digest}"),
        producer: id(run, task),
        version: Some(digest.clone()),
        bytes: Some(n as u64),
        calendar_contract: None,
    }
}

#[test]
fn the_count_rule_keeps_the_newest_runs_of_each_flow_whatever_their_age() {
    let mut items = Vec::new();
    for (run, age) in [("a1", 90), ("a2", 80), ("a3", 70), ("b1", 60), ("c1", 0)] {
        let mut w = work(run, "task", Some(true));
        w.submitted = Some(CUT - age * DAY);
        items.push(w);
    }
    let mut s = source("aaaa", items);
    s.run_flows = [
        ("a1", "etl.a"),
        ("a2", "etl.a"),
        ("a3", "etl.a"),
        ("b1", "etl.b"),
    ]
    .into_iter()
    .map(|(run, flow)| (run.to_owned(), flow.to_owned()))
    .collect();
    let window = Window {
        runs_per_flow: 2,
        days: 7,
    };
    let projection = project_window("g1", vec![s], false, window).unwrap();
    let mut runs: Vec<_> = collection(&projection, "runs")
        .iter()
        .map(|r| r["id"].as_str().unwrap().to_owned())
        .collect();
    runs.sort();
    // etl.a keeps its newest two, etl.b its one, and c1 (grouped by its
    // plan revision) is both the newest of its group and within 7 days.
    assert_eq!(runs, ["a2", "a3", "b1", "c1"]);
    assert_eq!(
        lookup_prefix(&projection, "runs", "a1/")[0].1["coverage"],
        "outside_window"
    );
    let root = &projection.root["data"]["window"];
    assert_eq!(root["runs_per_flow"], 2);
    assert_eq!(root["days"], 7);
    // Days only: nothing older than 7 days before the newest instant.
    let days_only = Window {
        runs_per_flow: 0,
        days: 7,
    };
    let mut s = source("aaaa", {
        let mut w = work("old", "task", Some(true));
        w.submitted = Some(CUT - 30 * DAY);
        vec![w, work("new", "task", Some(true))]
    });
    s.run_flows.clear();
    let projection = project_window("g1", vec![s], false, days_only).unwrap();
    assert_eq!(collection(&projection, "runs").len(), 1);
    assert!(
        !Window {
            runs_per_flow: 0,
            days: 0
        }
        .valid()
    );
}

#[test]
fn an_unreferenced_worker_registration_is_not_evidence() {
    let base = sources();
    let mut with_idle = sources();
    with_idle[0].workers.push(CatalogWorkspaceWorker {
        incarnation: "worker-idle".into(),
        logical_id: "idle".into(),
        host: Some("host-b".into()),
        slot: None,
        slots: None,
        registered_at_ms: Some(CUT),
    });
    let a = select(base).unwrap();
    let b = select(with_idle).unwrap();
    assert_eq!(a.digest, b.digest);
    let options = ExportOptions::default();
    assert_eq!(
        a.generation(&options).unwrap(),
        b.generation(&options).unwrap()
    );
    // Options that change what is published change the generation.
    let messages = ExportOptions {
        failure_messages: true,
        ..options
    };
    assert_ne!(
        a.generation(&options).unwrap(),
        a.generation(&messages).unwrap()
    );
    let narrower = ExportOptions {
        window: Window {
            runs_per_flow: 1,
            days: 1,
        },
        ..options
    };
    assert_ne!(
        a.generation(&options).unwrap(),
        a.generation(&narrower).unwrap()
    );
    // Keeping fewer generations does not change what one publishes.
    let keep = ExportOptions {
        keep_generations: Some(1),
        ..options
    };
    assert_eq!(
        a.generation(&options).unwrap(),
        a.generation(&keep).unwrap()
    );
    let projection = project("g1", sources()).unwrap();
    assert!(
        collection(&projection, "workers")
            .iter()
            .all(|w| w["id"] != "worker-idle")
    );
}

#[cfg(target_os = "linux")]
#[test]
fn keep_generations_prunes_after_the_head_moves_and_restages_leftovers() {
    let scratch = scratch("flow-catalog-prune");
    let output = scratch.0.join("output");
    fs::create_dir(&output).unwrap();
    let dir = |g: &str| output.join("generations").join(g);
    let names = || {
        let mut names: Vec<String> = fs::read_dir(output.join("generations"))
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect();
        names.sort();
        names
    };
    let head = || -> Value {
        serde_json::from_slice(&fs::read(output.join("catalog-v1.json")).unwrap()).unwrap()
    };
    let keep = ExportOptions {
        keep_generations: Some(2),
        ..ExportOptions::default()
    };
    let generation_of = |n: usize| {
        let items = (0..n)
            .map(|r| work(&format!("run-{r}"), "task", Some(true)))
            .collect();
        vec![source("aaaa", items)]
    };
    let mut published = Vec::new();
    for n in 1..=4 {
        let reply = publish(&output, generation_of(n), &keep).unwrap();
        assert_eq!(reply["unchanged"], false);
        published.push(reply["generation"].as_str().unwrap().to_owned());
        let served = head();
        assert_eq!(served["generation"], reply["generation"]);
        // The head is never dangling.
        assert!(
            dir(served["generation"].as_str().unwrap())
                .join("root.json")
                .is_file()
        );
        assert!(names().len() <= 2);
    }
    let mut expected = vec![published[2].clone(), published[3].clone()];
    expected.sort();
    assert_eq!(names(), expected);
    // Unchanged: the same generation, nothing staged or pruned.
    let again = publish(&output, generation_of(4), &keep).unwrap();
    assert_eq!(again["unchanged"], true);
    assert_eq!(again["pruned"], json!([]));
    assert_eq!(names(), expected);

    // A leftover stage of the next generation (killed before the head
    // moved: no sealed root, or one still beside `root.tmp`) is restaged.
    let next = select(generation_of(5)).unwrap().generation(&keep).unwrap();
    fs::create_dir_all(dir(&next).join("packs")).unwrap();
    fs::write(dir(&next).join("packs").join("torn.json.gz"), b"torn").unwrap();
    let reply = publish(&output, generation_of(5), &keep).unwrap();
    assert_eq!(reply["generation"], next);
    assert!(!dir(&next).join("packs").join("torn.json.gz").exists());
    assert_eq!(head()["generation"], next);
    // Without a count only generations that were never served go.
    let unserved = "native-00000000000000000000000000000000";
    fs::create_dir_all(dir(unserved)).unwrap();
    fs::write(dir(unserved).join("root.json"), b"{}").unwrap();
    fs::write(dir(unserved).join("root.tmp"), b"{}").unwrap();
    let all = ExportOptions::default();
    let reply = publish(&output, generation_of(5), &all).unwrap();
    assert_eq!(reply["pruned"], json!([unserved]));
    assert_eq!(names().len(), 2);
    assert!(
        publish(
            &output,
            generation_of(5),
            &ExportOptions {
                keep_generations: Some(0),
                ..all
            }
        )
        .is_err()
    );
}

#[cfg(target_os = "linux")]
#[test]
fn pending_names_exactly_the_publications_that_would_change_the_destination() {
    let scratch = scratch("flow-catalog-pending");
    let output = scratch.0.join("output");
    let keep = ExportOptions {
        keep_generations: Some(1),
        ..ExportOptions::default()
    };
    let generation_of = |n: usize| {
        let items = (0..n)
            .map(|r| work(&format!("run-{r}"), "task", Some(true)))
            .collect();
        vec![source("aaaa", items)]
    };
    let listing = || {
        let mut names: Vec<String> = fs::read_dir(&output)
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect();
        names.sort();
        names
    };
    // A missing destination is pending, and probing creates nothing.
    assert!(pending(&output, generation_of(1), &keep).unwrap());
    assert!(!output.exists());
    fs::create_dir(&output).unwrap();
    assert!(pending(&output, generation_of(1), &keep).unwrap());
    publish(&output, generation_of(1), &keep).unwrap();
    let before = listing();
    // Served: not pending, and the probe writes nothing.
    assert!(!pending(&output, generation_of(1), &keep).unwrap());
    assert_eq!(listing(), before);
    // New evidence, or other options, would publish.
    assert!(pending(&output, generation_of(2), &keep).unwrap());
    let messages = ExportOptions {
        failure_messages: true,
        ..keep
    };
    assert!(pending(&output, generation_of(1), &messages).unwrap());
    // A predecessor that pruning would remove is pending too.
    publish(&output, generation_of(2), &ExportOptions::default()).unwrap();
    assert!(!pending(&output, generation_of(2), &ExportOptions::default()).unwrap());
    assert!(pending(&output, generation_of(2), &keep).unwrap());
    publish(&output, generation_of(2), &keep).unwrap();
    assert!(!pending(&output, generation_of(2), &keep).unwrap());
    // Inconsistent options refuse, as publication does.
    let zero = ExportOptions {
        keep_generations: Some(0),
        ..ExportOptions::default()
    };
    assert!(pending(&output, generation_of(2), &zero).is_err());
}
