use super::*;
use flow_model::native_task::{
    Completion, Deployment, Invocation, InvocationId, LossPolicy, OutcomeStatus, TaskCommands,
};
use flow_store::native_task::{
    CatalogWorkspaceEdge, CatalogWorkspacePartition, CatalogWorkspaceReceipt, CatalogWorkspaceRun,
};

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

fn receipt(run: &str, task: &str, ok: bool) -> CatalogWorkspaceReceipt {
    CatalogWorkspaceReceipt {
        invocation: id(run, task),
        attempt: format!("attempt-{task}"),
        epoch: 1,
        commit: format!("commit-{run}-{task}"),
        outcome: identity::blob_digest(task.as_bytes()),
        succeeded: ok,
        worker: format!("worker-{run}"),
        attempts: vec![(format!("attempt-{task}"), "accepted".into())],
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

fn partition(
    run: &str,
    task: &str,
    asset: Option<&str>,
    key: Option<&str>,
    n: u8,
) -> CatalogWorkspacePartition {
    CatalogWorkspacePartition {
        asset: asset.map(Into::into),
        partition: key.map(Into::into),
        materialization: format!("materialization:{}", identity::blob_digest(&[n])),
        commit: format!("commit-{run}-{task}"),
        binding: format!("asset_binding:{}", identity::blob_digest(&[n, 1])),
        coordinate: format!("asset_coordinate:{}", identity::blob_digest(&[n, 2])),
        producer: id(run, task),
        calendar_contract: key.map(|_| "contract:sha256:cal".into()),
    }
}

const NS: &str = "workspace:r128:71d70f8ac2ce4b4fb6d5943e26407912";

/// Two dedicated sources that both use the stock run ID: a partitioned
/// window publication and a three-hop materialization chain.
fn sources() -> Vec<CatalogWorkspaceSource> {
    let deployment = |incarnation: &str| Deployment {
        namespace: NS.into(),
        incarnation: incarnation.into(),
    };
    let window = CatalogWorkspaceSource {
        deployment: deployment("bbbb"),
        backend: "sqlite",
        captured_at_ms: 20_000,
        runs: vec![CatalogWorkspaceRun {
            run: "local-preview-v1".into(),
            receipts: ["early", "late", "total"]
                .map(|t| receipt("local-preview-v1", t, true))
                .into(),
        }],
        partitions: vec![
            partition(
                "local-preview-v1",
                "total",
                Some("daily:total"),
                Some("civil-day:1"),
                1,
            ),
            partition(
                "local-preview-v1",
                "total",
                Some("daily:total"),
                Some("civil-day:2"),
                2,
            ),
            partition("local-preview-v1", "total", Some("summary:total"), None, 3),
        ],
        edges: vec![
            edge("local-preview-v1", "total", "early", "early"),
            edge("local-preview-v1", "total", "late", "late"),
        ],
        data_bindings: "mapped_window_sink",
    };
    let chain = CatalogWorkspaceSource {
        deployment: deployment("aaaa"),
        backend: "sqlite",
        captured_at_ms: 10_000,
        runs: vec![
            CatalogWorkspaceRun {
                run: "local-materialization-v1".into(),
                receipts: ["raw", "prepare", "totals"]
                    .map(|t| receipt("local-materialization-v1", t, true))
                    .into(),
            },
            CatalogWorkspaceRun {
                run: "local-preview-v1".into(),
                receipts: vec![receipt("local-preview-v1", "early", false)],
            },
        ],
        partitions: vec![
            partition(
                "local-materialization-v1",
                "totals",
                Some("sales:totals"),
                None,
                4,
            ),
            partition("local-materialization-v1", "totals", None, None, 5),
        ],
        edges: vec![
            edge("local-materialization-v1", "prepare", "record", "raw"),
            edge("local-materialization-v1", "totals", "amount", "prepare"),
        ],
        data_bindings: "materialization_dag",
    };
    vec![window, chain]
}

fn file(projection: &Projection, reference: &Value) -> Value {
    let (kind, bytes, _) = projection
        .pages
        .iter()
        .find(|(_, _, r)| r == reference)
        .expect("sealed file");
    catalog::read_page(&bytes[..], "g1", *kind, reference).unwrap()
}

/// Every record of a paged listing, following opaque `next` references.
fn listing(projection: &Projection, first: &Value) -> Vec<Value> {
    let mut out = Vec::new();
    let mut next = first.clone();
    while !next.is_null() {
        let page = file(projection, &next);
        assert_eq!(page["kind"], "page");
        out.extend(page["data"].as_array().unwrap().iter().cloned());
        next = page["page"]["next"].clone();
    }
    out
}

/// Exact derived-index lookup: one root range, one shard, one resource.
fn lookup(projection: &Projection, collection: &str, key: &str, reference: &Value) -> Value {
    let ranges = projection.root["data"]["derived"]["id_index"][collection]
        .as_array()
        .unwrap();
    let range = ranges
        .iter()
        .find(|r| r["first"].as_str().unwrap() <= key && key <= r["last"].as_str().unwrap())
        .unwrap_or_else(|| panic!("{key} not in a {collection} range"));
    let shard = file(projection, &range["ref"]);
    assert_eq!(shard["kind"], "derived");
    let row = shard["data"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["key"] == key && &r["ref"] == reference)
        .unwrap_or_else(|| panic!("{reference} not indexed"))
        .clone();
    let resource = file(projection, &row["resource"]);
    assert_eq!(resource["kind"], "resource");
    resource["data"].clone()
}

fn inv(inc: &str, run: &str, task: &str) -> Value {
    json!({"type":"invocation","deployment":inc,"run":run,"revision":"rev","task":task})
}

fn collection(projection: &Projection, name: &str) -> Vec<Value> {
    let entry = &projection.root["data"]["collections"][name];
    let rows = listing(projection, &entry["first"]);
    assert_eq!(rows.len() as u64, entry["total"].as_u64().unwrap());
    rows
}

#[test]
fn one_generation_pages_runs_invocations_assets_and_hops_across_sources() {
    let projection = project("g1", sources()).unwrap();
    let root = &projection.root;
    assert_eq!(root["schema"], "rustflow.read/1");
    assert_eq!(root["data"]["format"]["version"], "1.0");
    // The same stock run ID in two databases remains two runs, told apart by
    // the deployment in their refs, never by an encoded ID.
    let runs: Vec<_> = collection(&projection, "runs")
        .iter()
        .map(|r| (r["deployment"]["id"].clone(), r["id"].clone()))
        .collect();
    assert_eq!(
        runs,
        [
            (json!("aaaa"), json!("local-materialization-v1")),
            (json!("aaaa"), json!("local-preview-v1")),
            (json!("bbbb"), json!("local-preview-v1")),
        ]
    );
    assert_eq!(collection(&projection, "invocations").len(), 7);
    assert_eq!(collection(&projection, "attempts").len(), 7);
    let workers = collection(&projection, "workers");
    assert_eq!(workers.len(), 3);
    let assets = collection(&projection, "assets");
    let ids: Vec<_> = assets.iter().map(|a| a["id"].as_str().unwrap()).collect();
    assert_eq!(ids[1..], ["daily:total", "sales:totals", "summary:total"]);
    // An unnamed output keeps its native binding ID and no fabricated key.
    assert!(ids[0].starts_with("asset_binding:sha256:"));
    assert_eq!(assets[0]["key"], Value::Null);
    assert_eq!(assets[0]["partitioning"], Value::Null);
    assert_eq!(root["data"]["captured_at"], "1970-01-01T00:00:10.000Z");
    let cuts = root["data"]["cut"]["sources"].as_array().unwrap();
    assert_eq!(
        cuts[0]["deployment"],
        json!({"type":"deployment","id":"aaaa"})
    );
    assert_eq!(cuts[1]["input_route"], "mapped_window_sink");

    // Partitions are native keys plus a dimension definition on the asset.
    let daily_ref = json!({"type":"asset","id":"daily:total"});
    let daily = lookup(&projection, "assets", "daily:total", &daily_ref);
    assert_eq!(
        daily["partitioning"],
        json!({"dimensions":[{"name":"civil_day","kind":"civil_day",
            "calendar_contract":"contract:sha256:cal"}]})
    );
    let rows = listing(&projection, &daily["links"]["materializations"]);
    assert_eq!(
        rows.iter()
            .map(|m| m["partition_key"].clone())
            .collect::<Vec<_>>(),
        [json!("civil-day:1"), json!("civil-day:2")]
    );
    assert!(
        rows.iter()
            .all(|m| m["producer"] == inv("bbbb", "local-preview-v1", "total"))
    );

    // Three hops: asset -> producer invocation -> prepare -> raw.
    let sales = lookup(
        &projection,
        "assets",
        "sales:totals",
        &json!({"type":"asset","id":"sales:totals"}),
    );
    assert_eq!(sales["partitioning"], json!({"dimensions":[]}));
    let [m] = &listing(&projection, &sales["links"]["materializations"])[..] else {
        panic!("one materialization")
    };
    assert_eq!(m["partition_key"], Value::Null);
    let mut target = m["producer"].clone();
    let mut path = vec![target["task"].clone()];
    loop {
        let task = target["task"].as_str().unwrap().to_owned();
        let invocation = lookup(&projection, "invocations", &task, &target);
        assert_eq!(
            invocation["run"],
            json!({"type":"run","id":"local-materialization-v1","deployment":"aaaa"})
        );
        let inputs = listing(&projection, &invocation["links"]["inputs"]);
        let Some(edge) = inputs.first() else { break };
        assert_eq!(edge["layer"], "execution");
        assert_eq!(edge["evidence"]["kind"], "data_input");
        assert_eq!(edge["to"], target);
        target = edge["from"].clone();
        path.push(target["task"].clone());
    }
    assert_eq!(path, [json!("totals"), json!("prepare"), json!("raw")]);
    // A failed acceptance in the other run of that source is listed.
    let failed = lookup(
        &projection,
        "invocations",
        "early",
        &inv("aaaa", "local-preview-v1", "early"),
    );
    assert_eq!(failed["status"], "failed");
    let [attempt] = &listing(&projection, &failed["links"]["attempts"])[..] else {
        panic!("one attempt")
    };
    assert_eq!(attempt["status"], "failed");
    assert_eq!(
        attempt["worker"],
        json!({"type":"worker","id":"worker-local-preview-v1","deployment":"aaaa"})
    );
    // A run links exactly its own invocations, as a paged relation.
    let run_ref = json!({"type":"run","id":"local-preview-v1","deployment":"bbbb"});
    let run = lookup(&projection, "runs", "local-preview-v1", &run_ref);
    let members = listing(&projection, &run["links"]["invocations"]);
    assert_eq!(
        members,
        ["early", "late", "total"].map(|t| inv("bbbb", "local-preview-v1", t))
    );

    // The selected cut is the same for the same evidence in either input order.
    let mut reversed = sources();
    reversed.reverse();
    assert_eq!(project("g1", reversed).unwrap().root, projection.root);
}

#[test]
fn collections_and_relations_page_beyond_one_page() {
    let mut source = sources().pop().unwrap();
    source.partitions.clear();
    source.edges.clear();
    source.runs = vec![CatalogWorkspaceRun {
        run: "wide".into(),
        receipts: (0..60)
            .map(|n| receipt("wide", &format!("t{n:02}"), true))
            .collect(),
    }];
    let projection = project("g1", vec![source]).unwrap();
    let entry = &projection.root["data"]["collections"]["invocations"];
    assert_eq!(entry["total"], 60);
    let first = file(&projection, &entry["first"]);
    assert_eq!(first["page"]["count"], 25);
    assert_eq!(first["page"]["number"], 1);
    assert_eq!(collection(&projection, "invocations").len(), 60);
    let run = lookup(
        &projection,
        "runs",
        "wide",
        &json!({"type":"run","id":"wide","deployment":"aaaa"}),
    );
    assert_eq!(listing(&projection, &run["links"]["invocations"]).len(), 60);
    // Derived shards stay small and do not bound the collection.
    assert_eq!(
        projection.root["data"]["derived"]["id_index"]["invocations"]
            .as_array()
            .unwrap()
            .len(),
        8
    );
}

#[test]
fn equal_keys_stay_in_one_derived_shard() {
    let mut source = sources().pop().unwrap();
    source.partitions.clear();
    source.edges.clear();
    source.runs = (0..12)
        .map(|n| {
            let run = format!("r{n:02}");
            CatalogWorkspaceRun {
                receipts: vec![receipt(&run, "same", true)],
                run,
            }
        })
        .collect();
    let projection = project("g1", vec![source]).unwrap();
    let ranges = projection.root["data"]["derived"]["id_index"]["invocations"]
        .as_array()
        .unwrap();
    // One exact key is one shard, however many runs reuse the task name.
    assert_eq!(ranges.len(), 1);
    assert_eq!(
        file(&projection, &ranges[0]["ref"])["data"]
            .as_array()
            .unwrap()
            .len(),
        12
    );
}

#[test]
fn native_attempt_states_map_to_the_public_lifecycle() {
    for (native, status) in [
        ("retry_failed", "failed"),
        ("expired", "unknown_effects"),
        ("held", "blocked"),
        ("dispatch", "running"),
    ] {
        assert_eq!(attempt_status(native, false, true).unwrap(), status);
    }
    assert_eq!(
        attempt_status("accepted success", true, true).unwrap(),
        "succeeded"
    );
    assert_eq!(
        attempt_status("accepted failure", true, false).unwrap(),
        "failed"
    );
    assert!(attempt_status("claimed", false, true).is_err());
    assert_eq!(
        instant(1_730_592_000_123).unwrap(),
        "2024-11-03T00:00:00.123Z"
    );
}

#[test]
fn retained_predecessors_project_as_declared_edges_not_data_inputs() {
    let mut source = sources().pop().unwrap();
    source.data_bindings = "retained_predecessors";
    for e in &mut source.edges {
        e.input = None;
    }
    let projection = project("g1", vec![source]).unwrap();
    let target = inv("aaaa", "local-materialization-v1", "totals");
    let detail = lookup(&projection, "invocations", "totals", &target);
    assert_eq!(detail["input_route"], "retained_predecessors");
    let [edge] = &listing(&projection, &detail["links"]["inputs"])[..] else {
        panic!("one edge")
    };
    assert_eq!(edge["layer"], "declared");
    assert_eq!(edge["evidence"], json!({"kind":"predecessor"}));
    assert_eq!(
        edge["from"],
        inv("aaaa", "local-materialization-v1", "prepare")
    );
    assert!(
        edge["id"]
            .as_str()
            .unwrap()
            .starts_with("lineage_edge:sha256:")
    );
}

#[test]
fn runs_of_one_source_that_reuse_task_names_keep_their_own_edges() {
    let mut source = sources().pop().unwrap();
    source.data_bindings = "retained_predecessors";
    source.runs = ["approved:adhoc", "approved:nightly"]
        .map(|run| CatalogWorkspaceRun {
            run: run.into(),
            receipts: ["extract", "report"].map(|t| receipt(run, t, true)).into(),
        })
        .into();
    source.partitions.clear();
    source.edges = ["approved:adhoc", "approved:nightly"]
        .map(|run| {
            let mut e = edge(run, "report", "rows", "extract");
            e.input = None;
            e
        })
        .into();
    let projection = project("g1", vec![source]).unwrap();
    for run in ["approved:adhoc", "approved:nightly"] {
        let detail = lookup(
            &projection,
            "invocations",
            "report",
            &inv("aaaa", run, "report"),
        );
        let from: Vec<_> = listing(&projection, &detail["links"]["inputs"])
            .iter()
            .map(|e| e["from"].clone())
            .collect();
        assert_eq!(from, [inv("aaaa", run, "extract")]);
    }
}

#[test]
fn contradictory_or_crossed_sources_refuse_the_whole_generation() {
    #[track_caller]
    fn refuse(change: &dyn Fn(&mut Vec<CatalogWorkspaceSource>)) {
        let mut s = sources();
        change(&mut s);
        assert!(matches!(project("g1", s), Err(UNAVAILABLE)));
    }
    refuse(&|s| s[1].deployment.incarnation = "bbbb".into());
    refuse(&|s| {
        s[1].deployment.namespace = "workspace:r128:00000000000000000000000000000000".into()
    });
    // An edge whose consumer is not a selected receipt is not silently dropped.
    refuse(&|s| {
        s[0].edges
            .push(edge("local-preview-v1", "absent", "x", "early"))
    });
    // Unnamed (predecessor) edges and named DATA edges cannot be mixed
    // across routes: each source states which kind it retained.
    refuse(&|s| s[0].edges[0].input = None);
    refuse(&|s| s[0].data_bindings = "retained_predecessors");
    refuse(&|s| s[0].data_bindings = "something_else");
    // A native attempt state outside the mapped vocabulary never leaks.
    refuse(&|s| {
        s[0].runs[0].receipts[0]
            .attempts
            .insert(0, ("a0".into(), "claimed".into()))
    });
    // One asset key with contradictory partitioning across sources.
    refuse(&|s| s[0].partitions[0].calendar_contract = None);
    refuse(&|s| {
        s[0].partitions.push(partition(
            "local-preview-v1",
            "total",
            Some("sales:totals"),
            Some("civil-day:5"),
            9,
        ));
    });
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
    let sealed = root["data"]["cut"]["sources"].as_array().unwrap();
    assert_eq!(sealed.len(), 2);
    assert_eq!(
        sealed
            .iter()
            .map(|s| s["counts"]["runs"].as_u64().unwrap())
            .sum::<u64>(),
        3
    );
    let first_page = &root["data"]["collections"]["runs"]["first"];
    let rows: Value = serde_json::from_slice(
        &fs::read(output.join(first_page["path"].as_str().unwrap())).unwrap(),
    )
    .unwrap();
    let mut runs: Vec<_> = rows["data"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["id"].as_str().unwrap().to_owned())
        .collect();
    runs.sort();
    assert_eq!(runs, ["adhoc", "nightly", "nightly"]);

    // Killed after staging every page and the sealed root but before the
    // switch: the previous head is still served and the staged generation
    // is unreferenced. Nothing in the destination needs repair.
    let generation = new_generation().unwrap();
    let staged = project(&generation, read_sources(&dbs, false).unwrap()).unwrap();
    let prepared = prepare_root(&output, &generation, &staged.pages, &[], &staged.root).unwrap();
    drop(prepared);
    assert_eq!(fs::read(output.join("catalog-v1.json")).unwrap(), head);
    assert!(
        output
            .join("generations")
            .join(&generation)
            .join("root.tmp")
            .exists()
    );

    // A new export reads fresh snapshots and switches the head.
    let next = execute(&args).unwrap();
    assert_ne!(next["generation"], first["generation"]);
    let root: Value =
        serde_json::from_slice(&fs::read(output.join("catalog-v1.json")).unwrap()).unwrap();
    assert_eq!(root["generation"], next["generation"]);
    // The same native evidence yields the same selected cut.
    assert_eq!(root["data"]["cut"]["digest"], first["cut"]);
    // The read-model web app ships beside the legacy reader, byte for byte.
    for (name, bytes) in READ_APP {
        assert_eq!(fs::read(output.join(name)).unwrap(), bytes, "{name}");
    }
    assert!(output.join("index.html").is_file());

    // Too many sources, a missing source, or a duplicated source refuse
    // before any staging.
    let before = fs::read_dir(output.join("generations")).unwrap().count();
    let mut many = args.clone();
    many.extend((0..MAX_SOURCES).map(|_| dbs[0].clone()));
    assert!(execute(&many).is_err());
    let mut missing = args.clone();
    missing.push(scratch.0.join("absent.sqlite").into_os_string());
    assert!(execute(&missing).is_err());
    let mut duplicated = args.clone();
    duplicated.push(dbs[0].clone());
    assert!(execute(&duplicated).is_err());
    assert_eq!(
        fs::read_dir(output.join("generations")).unwrap().count(),
        before
    );
}
