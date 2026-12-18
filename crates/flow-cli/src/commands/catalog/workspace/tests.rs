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
        captured_at: 20,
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
        data_bindings: "mapped-window-sink",
    };
    let chain = CatalogWorkspaceSource {
        deployment: deployment("aaaa"),
        captured_at: 10,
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
        data_bindings: "materialization-dag",
    };
    vec![window, chain]
}

fn page(projection: &Projection, reference: &Value) -> Value {
    let (kind, bytes, _) = projection
        .pages
        .iter()
        .find(|(_, _, r)| r == reference)
        .expect("sealed page");
    catalog::read_page(&bytes[..], "g1", *kind, reference).unwrap()
}

fn lookup(projection: &Projection, kind: &str, id: &str) -> Value {
    // One root range, then exactly one index shard and one detail page.
    let ranges = projection.root["indexes"][kind].as_array().unwrap();
    let range = ranges
        .iter()
        .find(|r| r["first"].as_str().unwrap() <= id && id <= r["last"].as_str().unwrap())
        .unwrap_or_else(|| panic!("{id} not in a {kind} range"));
    let rows = page(projection, &range["ref"]);
    let row = rows
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["id"] == id)
        .unwrap();
    page(projection, &row["detail"])
}

#[test]
fn one_generation_indexes_runs_tasks_assets_partitions_and_hops_across_sources() {
    let projection = project("g1", sources()).unwrap();
    let root = &projection.root;
    let ids = |kind: &str| {
        let mut out = Vec::new();
        for range in root["indexes"][kind].as_array().unwrap() {
            for row in page(&projection, &range["ref"]).as_array().unwrap() {
                out.push(row["id"].as_str().unwrap().to_owned());
            }
        }
        out
    };
    // The same stock run ID in two databases remains two distinct runs.
    assert_eq!(
        ids("run"),
        [
            "run/aaaa/local-materialization-v1",
            "run/aaaa/local-preview-v1",
            "run/bbbb/local-preview-v1"
        ]
    );
    let tasks = ids("task");
    assert_eq!(tasks.len(), 7);
    // Seven tasks use a shard per eight rows; assets sort by key.
    assert_eq!(root["indexes"]["task"].as_array().unwrap().len(), 1);
    assert_eq!(
        ids("asset")[..3],
        [
            "asset/daily:total",
            "asset/sales:totals",
            "asset/summary:total"
        ]
    );
    assert!(ids("asset")[3].starts_with("binding/asset_binding:sha256:"));
    assert_eq!(root["native"]["incarnation"], "multi-source");
    let cuts = root["workspace_sources"].as_array().unwrap();
    assert_eq!(
        cuts.iter()
            .map(|c| c["incarnation"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["aaaa", "bbbb"]
    );
    assert_eq!(root["freshness"]["captured_at"], 10);
    assert_eq!(root["read_model"], "rustflow.workspace-catalog/1");

    // Partitions of one asset, each attributed to its producing receipt.
    let daily = lookup(&projection, "asset", "asset/daily:total");
    assert_eq!(daily["schema"], "rustflow.workspace.asset/1");
    assert_eq!(daily["asset_key"], "daily:total");
    let rows = daily["materializations"].as_array().unwrap();
    assert_eq!(
        rows.iter()
            .map(|m| m["partition"].clone())
            .collect::<Vec<_>>(),
        [
            json!({"kind":"civil-day","day_start_local_seconds":1}),
            json!({"kind":"civil-day","day_start_local_seconds":2})
        ]
    );
    assert!(
        rows.iter()
            .all(|m| m["producer"] == "task/bbbb/local-preview-v1/total")
    );
    // An unnamed binding is not given a fabricated key or partition.
    let unnamed = ids("asset")[3].clone();
    let unnamed = lookup(&projection, "asset", &unnamed);
    assert_eq!(unnamed["asset_key"], Value::Null);
    assert_eq!(
        unnamed["materializations"][0]["partition"],
        json!({"kind":"not-retained"})
    );

    // Three hops: asset -> producer task -> prepare -> raw, via exact commits.
    let asset = lookup(&projection, "asset", "asset/sales:totals");
    assert_eq!(
        asset["materializations"][0]["partition"],
        json!({"kind":"whole-asset"})
    );
    let mut target = asset["materializations"][0]["producer"]
        .as_str()
        .unwrap()
        .to_owned();
    let mut path = vec![target.clone()];
    loop {
        let task = lookup(&projection, "task", &target);
        assert_eq!(task["deployment"]["incarnation"], "aaaa");
        assert_eq!(task["links"]["run"], "run/aaaa/local-materialization-v1");
        let Some(input) = task["inputs"].as_array().unwrap().first() else {
            break;
        };
        assert_eq!(input["kind"], "data-input");
        target = input["upstream"].as_str().unwrap().to_owned();
        path.push(target.clone());
    }
    assert_eq!(
        path,
        [
            "task/aaaa/local-materialization-v1/totals",
            "task/aaaa/local-materialization-v1/prepare",
            "task/aaaa/local-materialization-v1/raw"
        ]
    );
    // A failed acceptance in the other run of that source is listed, not hidden.
    let failed = lookup(&projection, "task", "task/aaaa/local-preview-v1/early");
    assert_eq!(failed["receipt"]["outcome"], "failed");
    assert_eq!(failed["attempts"][0]["status"], "accepted");
    assert_eq!(failed["receipt"]["epoch"], 1);
    // A run links exactly its own accepted receipts.
    let run = lookup(&projection, "run", "run/bbbb/local-preview-v1");
    assert_eq!(
        run["links"]["tasks"],
        json!([
            "task/bbbb/local-preview-v1/early",
            "task/bbbb/local-preview-v1/late",
            "task/bbbb/local-preview-v1/total"
        ])
    );

    // The selected cut is the same for the same evidence in either input order.
    let mut reversed = sources();
    reversed.reverse();
    assert_eq!(project("g1", reversed).unwrap().root, projection.root);
}

#[test]
fn retained_predecessors_project_as_declared_edges_not_data_inputs() {
    let mut source = sources().pop().unwrap();
    source.data_bindings = "retained-predecessors";
    for e in &mut source.edges {
        e.input = None;
    }
    let projection = project("g1", vec![source]).unwrap();
    let detail = lookup(
        &projection,
        "task",
        "task/aaaa/local-materialization-v1/totals",
    );
    assert_eq!(
        detail["inputs"],
        json!([{"kind":"predecessor","name":null,
            "upstream":"task/aaaa/local-materialization-v1/prepare",
            "upstream_commit":"commit-local-materialization-v1-prepare"}])
    );
    assert_eq!(detail["inputs_retained_by"], "retained-predecessors");
}

#[test]
fn runs_of_one_source_that_reuse_task_names_keep_their_own_edges() {
    let mut source = sources().pop().unwrap();
    source.data_bindings = "retained-predecessors";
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
        let detail = lookup(&projection, "task", &format!("task/aaaa/{run}/report"));
        let targets: Vec<_> = detail["inputs"]
            .as_array()
            .unwrap()
            .iter()
            .map(|e| e["upstream"].as_str().unwrap().to_owned())
            .collect();
        assert_eq!(targets, [format!("task/aaaa/{run}/extract")]);
    }
}

#[test]
fn contradictory_or_crossed_sources_refuse_the_whole_generation() {
    let refuse = |change: &dyn Fn(&mut Vec<CatalogWorkspaceSource>)| {
        let mut s = sources();
        change(&mut s);
        assert!(matches!(project("g1", s), Err(UNAVAILABLE)));
    };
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
    refuse(&|s| s[0].data_bindings = "retained-predecessors");
    refuse(&|s| s[0].runs[0].receipts[0].invocation.task = "bad task".into());
    refuse(&|s| {
        let rows = (0..=MAX_DETAIL_ROWS as u8).map(|n| {
            partition(
                "local-preview-v1",
                "total",
                Some("daily:total"),
                Some("x"),
                n + 10,
            )
        });
        s[0].partitions.extend(rows);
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
    assert_eq!(root["workspace_sources"].as_array().unwrap().len(), 2);
    let sealed = root["workspace_sources"].as_array().unwrap();
    assert_eq!(
        sealed
            .iter()
            .map(|s| s["runs"].as_u64().unwrap())
            .sum::<u64>(),
        3
    );
    let range = &root["indexes"]["run"][0];
    let rows: Value = serde_json::from_slice(
        &fs::read(output.join(range["ref"]["path"].as_str().unwrap())).unwrap(),
    )
    .unwrap();
    let mut runs: Vec<_> = rows["data"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| {
            r["id"]
                .as_str()
                .unwrap()
                .rsplit('/')
                .next()
                .unwrap()
                .to_owned()
        })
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
    assert_eq!(root["native"]["read_cut"], first["native"]["read_cut"]);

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
