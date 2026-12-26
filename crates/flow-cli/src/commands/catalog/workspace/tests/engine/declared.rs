//! R32-G03: the declared layer of an engine deployment as static
//! OpenLineage JobEvents and DatasetEvents.
use super::*;
use crate::commands::catalog::engine_lineage::{PRODUCER, RFLOW_TASK};
use flow_engine::structure::{AssetBinding, AssetStructure, UsesOrigin};

const RFLOW_STRUCTURE: &str =
    "urn:rustflow:openlineage:facet:rflow_structure:1-0-0#/$defs/RflowStructureJobFacet";
const RFLOW_ASSET: &str =
    "urn:rustflow:openlineage:facet:rflow_asset:1-0-0#/$defs/RflowAssetDatasetFacet";

const MODULE: &str = "\
\"\"\"Customer dimension.\"\"\"


def extract():
    \"\"\"Read the customers.\"\"\"
    return read_the_customer_rows()


def load(rows, target):
    \"\"\"Merge the rows into the dimension.\"\"\"
    return None


def regions(source):
    return 1


def audit(source):
    return 1
";

fn uses(clauses: &[(&str, &[&str])]) -> BTreeMap<String, Vec<String>> {
    clauses
        .iter()
        .map(|(c, roles)| ((*c).into(), roles.iter().map(|r| (*r).into()).collect()))
        .collect()
}

fn bind(parameter: &str, asset: &str, clauses: &[(&str, &[&str])]) -> AssetBinding {
    AssetBinding {
        parameter: parameter.into(),
        asset: asset.into(),
        uses: uses(clauses),
        uses_origin: if clauses.is_empty() {
            UsesOrigin::None
        } else {
            UsesOrigin::Python
        },
    }
}

fn roles(pairs: &[(&str, &[&str])]) -> AssetStructure {
    AssetStructure {
        roles: uses(pairs),
        ..AssetStructure::default()
    }
}

/// `pipelines.customers`: extract -> load, which binds `dw:dim_customer`
/// with `Uses(match="key", order="valid_from", write=["key", "valid_from"])`;
/// regions binds `crm:customers` with `Uses(group="region")`; audit binds it
/// without uses. Submitted as two runs and not started.
fn structured_runs(db: &Path) {
    use flow_runtime::exec::python::CodeRef;
    let mut engine =
        Engine::open(SqliteStore::initialize(db, "workspace:declared").unwrap()).unwrap();
    let mut tasks = vec![
        spec("extract", TriggerRule::AllSuccess, Vec::new()),
        spec("load", TriggerRule::AllSuccess, vec![data("extract")]),
        spec("regions", TriggerRule::AllSuccess, Vec::new()),
        spec(
            "audit",
            TriggerRule::AllSuccess,
            vec![EdgeSpec::control("load")],
        ),
    ];
    tasks.sort_by(|a, b| a.task.cmp(&b.task));
    let mut plan = PlanSpec::new(tasks);
    plan.code = Some(CodeRef::single_file("pipelines.customers", MODULE).to_code());
    plan.structure.assets.insert(
        "dw:dim_customer".into(),
        roles(&[("key", &["customer_id"]), ("valid_from", &["valid_from"])]),
    );
    plan.structure.assets.insert(
        "crm:customers".into(),
        roles(&[
            ("key", &["customer_id"]),
            ("region", &["region", "country"]),
        ]),
    );
    plan.structure.bindings.insert(
        "load".into(),
        vec![bind(
            "target",
            "dw:dim_customer",
            &[
                ("match", &["key"]),
                ("order", &["valid_from"]),
                ("write", &["key", "valid_from"]),
            ],
        )],
    );
    plan.structure.bindings.insert(
        "regions".into(),
        vec![bind("source", "crm:customers", &[("group", &["region"])])],
    );
    plan.structure
        .bindings
        .insert("audit".into(), vec![bind("source", "crm:customers", &[])]);
    for name in ["customers-1", "customers-2"] {
        engine
            .submit(
                &plan,
                &RunRequest {
                    run: Some(name.into()),
                    parameters: identity::blob_digest(b"p"),
                    deadline_at_ms: None,
                    max_running: None,
                    context: None,
                },
            )
            .unwrap();
    }
}

/// Every `columnLineage` facet of the events, by output dataset name.
fn column_lineage(events: &[Value]) -> Vec<(String, Value)> {
    events
        .iter()
        .flat_map(|e| e["outputs"].as_array().into_iter().flatten())
        .chain(
            events
                .iter()
                .flat_map(|e| e["inputs"].as_array().into_iter().flatten()),
        )
        .chain(events.iter().map(|e| &e["dataset"]))
        .filter_map(|d| {
            let facet = d.get("facets")?.get("columnLineage")?;
            Some((d["name"].as_str().unwrap().to_owned(), facet.clone()))
        })
        .collect()
}

/// R32-G03-3: no `fields` entry is ever emitted.
fn no_fields(events: &[Value]) {
    for (name, facet) in column_lineage(events) {
        assert_eq!(facet["fields"], json!({}), "{name}: fields emitted");
        for entry in facet["dataset"].as_array().unwrap() {
            assert!(entry.get("inputFields").is_none(), "{name}: {entry}");
        }
    }
}

fn job<'a>(events: &'a [Value], name: &str) -> &'a Value {
    let found: Vec<_> = events.iter().filter(|e| e["job"]["name"] == name).collect();
    assert_eq!(found.len(), 1, "one JobEvent of {name}");
    found[0]
}

/// R32-G03-1 and R32-G03-3: `Uses(match=, order=, write=)` and
/// `Uses(group=)` yield only `INDIRECT` entries described as declared, on
/// the written asset and the sole output of a read-only binding; `fields`
/// stays empty; the jobs, datasets and structure are the plan's.
#[test]
fn declared_uses_are_indirect_dataset_influences_only() {
    let dir = scratch("engine-declared-uses");
    let db = dir.0.join("customers.db");
    structured_runs(&db);
    let export = lineage_of(&db);
    assert!(export.skipped.is_empty());
    let declared = &export.declared;
    let dag = "pipelines.customers";
    // One DAG job, one job per task, one dataset per bound asset; both runs
    // share one revision, so the events are not repeated.
    let jobs: Vec<&str> = declared
        .iter()
        .filter_map(|e| e["job"]["name"].as_str())
        .collect();
    assert_eq!(jobs.len(), 5, "{jobs:?}");
    let datasets: BTreeSet<&str> = declared
        .iter()
        .filter_map(|e| e["dataset"]["name"].as_str())
        .collect();
    assert_eq!(
        datasets,
        BTreeSet::from(["crm:customers", "dw:dim_customer"])
    );
    for e in declared {
        assert_eq!(e["producer"], PRODUCER);
        assert!(e.get("run").is_none() && e.get("eventType").is_none());
        let family = if e.get("job").is_some() {
            "JobEvent"
        } else {
            "DatasetEvent"
        };
        assert_eq!(
            e["schemaURL"],
            format!("https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/{family}")
        );
    }

    let root = job(declared, dag);
    let structure = &root["job"]["facets"]["rflow_structure"];
    assert_eq!(structure["_schemaURL"], RFLOW_STRUCTURE);
    assert_eq!(
        (&structure["level"], &structure["dagSource"]),
        (&json!("declared"), &json!("module"))
    );
    assert_eq!(
        structure["tasks"],
        json!(["audit", "extract", "load", "regions"])
    );
    assert_eq!(
        structure["edges"],
        json!([
            {"from":"load","to":"audit","kind":"control","optional":false},
            {"from":"extract","to":"load","kind":"data","parameter":"rows","slot":"return",
                "optional":false}
        ])
    );
    assert_eq!(
        root["job"]["facets"]["documentation"]["description"],
        "Customer dimension."
    );
    let assets = |e: &Value, side: &str| -> Vec<String> {
        e[side]
            .as_array()
            .into_iter()
            .flatten()
            .map(|d| d["name"].as_str().unwrap().to_owned())
            .collect()
    };
    assert_eq!(assets(root, "inputs"), ["crm:customers", "dw:dim_customer"]);
    assert_eq!(assets(root, "outputs"), ["dw:dim_customer"]);

    let load = job(declared, &format!("{dag}.load"));
    assert_eq!(
        load["job"]["facets"]["rflow_task"]["_schemaURL"],
        RFLOW_TASK
    );
    assert_eq!(
        load["job"]["facets"]["documentation"]["description"],
        "Merge the rows into the dimension."
    );
    // A match binding reads the asset it writes.
    assert_eq!(
        assets(load, "inputs"),
        [format!("{dag}/extract/return"), "dw:dim_customer".into()]
    );
    assert_eq!(
        assets(load, "outputs"),
        [format!("{dag}/load/return"), "dw:dim_customer".into()]
    );
    let lineage = column_lineage(declared);
    let names: Vec<&str> = lineage.iter().map(|(n, _)| n.as_str()).collect();
    // The written asset carries its own binding's uses, and regions' sole
    // output its read-only uses; the value of load claims nothing.
    assert_eq!(names, ["dw:dim_customer", &format!("{dag}/regions/return")]);
    let entries = |n: usize| {
        lineage[n].1["dataset"]
            .as_array()
            .unwrap()
            .iter()
            .map(|e| {
                (
                    e["name"].as_str().unwrap().to_owned(),
                    e["field"].as_str().unwrap().to_owned(),
                    e["transformations"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|t| t["subtype"].as_str().unwrap().to_owned())
                        .collect::<Vec<_>>(),
                )
            })
            .collect::<Vec<_>>()
    };
    let s = |v: &str| v.to_owned();
    assert_eq!(
        entries(0),
        [
            (s("dw:dim_customer"), s("customer_id"), vec![s("JOIN")]),
            (s("dw:dim_customer"), s("valid_from"), vec![s("SORT")]),
        ]
    );
    assert_eq!(
        entries(1),
        [
            (s("crm:customers"), s("region"), vec![s("GROUP_BY")]),
            (s("crm:customers"), s("country"), vec![s("GROUP_BY")]),
        ]
    );
    for (_, facet) in &lineage {
        for entry in facet["dataset"].as_array().unwrap() {
            assert_eq!(entry["namespace"], export.namespace.assets());
            for t in entry["transformations"].as_array().unwrap() {
                assert_eq!(
                    (&t["type"], &t["masking"]),
                    (&json!("INDIRECT"), &json!(false))
                );
                assert!(
                    t["description"]
                        .as_str()
                        .unwrap()
                        .starts_with("declared: Uses(")
                );
            }
        }
    }
    no_fields(declared);
    // A binding without uses reads its asset and claims no influence.
    let audit = job(declared, &format!("{dag}.audit"));
    assert_eq!(assets(audit, "inputs"), ["crm:customers"]);
    assert!(audit["job"]["facets"].get("documentation").is_none());

    let [customers] = declared
        .iter()
        .filter(|e| e["dataset"]["name"] == "crm:customers")
        .collect::<Vec<_>>()[..]
    else {
        panic!("one DatasetEvent of crm:customers");
    };
    let facets = customers["dataset"]["facets"].as_object().unwrap();
    assert_eq!(facets.keys().collect::<Vec<_>>(), ["rflow_asset"]);
    let facet = &facets["rflow_asset"];
    assert_eq!(facet["_schemaURL"], RFLOW_ASSET);
    assert_eq!(
        (&facet["level"], &facet["asset"]),
        (&json!("declared"), &json!("crm:customers"))
    );
    assert_eq!(
        facet["roles"],
        json!({"key":["customer_id"],"region":["region","country"]})
    );
    assert_eq!(
        facet["bindings"],
        json!([
            {"job":format!("{dag}.audit"),"parameter":"source","usesOrigin":"none"},
            {"job":format!("{dag}.regions"),"parameter":"source","usesOrigin":"python",
                "uses":{"group":["region"]}}
        ])
    );
    // The run events name no asset: a binding is not a materialization.
    let text = serde_json::to_string(&export.events).unwrap();
    assert!(!text.contains("dim_customer") && !text.contains("crm:customers"));

    // R32-G03-4: replaying the same store gives the same bytes.
    assert_eq!(
        serde_json::to_vec(&lineage_of(&db).declared).unwrap(),
        serde_json::to_vec(declared).unwrap()
    );
}

/// R32-G03-2: a plan without uses yields JobEvents with the declared inputs,
/// outputs and docstrings and no column lineage; the static events carry no
/// value, host, path or source text.
#[test]
fn a_plan_without_uses_has_no_column_lineage() {
    let dir = scratch("engine-declared-plain");
    let db = dir.0.join("orders.db");
    facts_runs(&db, "workspace:facts", &["orders-1", "orders-2"]);
    let export = lineage_of(&db);
    let declared = &export.declared;
    let dag = "pipelines.orders";
    assert_eq!(declared.len(), 4, "a DAG and three task jobs, no dataset");
    assert!(column_lineage(declared).is_empty());
    no_fields(declared);
    let root = job(declared, dag);
    assert_eq!(
        root["job"]["facets"]["documentation"],
        json!({"_producer":PRODUCER,
            "_schemaURL":"https://openlineage.io/spec/facets/1-1-0/DocumentationJobFacet.json#/$defs/DocumentationJobFacet",
            "description":"Orders pipeline.","contentType":"text/plain"})
    );
    assert!(root.get("inputs").is_none() && root.get("outputs").is_none());
    let report = job(declared, &format!("{dag}.report"));
    assert_eq!(
        report["inputs"],
        json!([{"namespace":export.namespace.values(),"name":format!("{dag}/clean/return")}])
    );
    assert_eq!(
        report["outputs"],
        json!([{"namespace":export.namespace.values(),"name":format!("{dag}/report/return")}])
    );
    assert_eq!(
        job(declared, &format!("{dag}.extract"))["job"]["facets"]["documentation"]["description"],
        "Read today's orders.\n\nReturns one Arrow table."
    );
    // The first run's creation is the time of the declared events.
    let first = export
        .events
        .iter()
        .find(|e| e["job"]["name"] == dag)
        .unwrap();
    assert!(
        declared
            .iter()
            .all(|e| e["eventTime"] == first["eventTime"])
    );
    let text = serde_json::to_string(declared).unwrap();
    for leak in [
        String::from_utf8(secret()).unwrap(),
        "facts-host".into(),
        dir.0.display().to_string(),
        "fetch_rows_from_the_orders_api".into(),
    ] {
        assert!(!text.contains(&leak), "{leak} leaked");
    }
}
