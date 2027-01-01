//! The declared layer as static OpenLineage 2-0-2 events: what each plan
//! revision the exported runs used states, before anything ran.
//!
//! Per `(DAG, plan revision)` of those runs:
//! - a JobEvent of the job `DAG` with `jobType`, `rflow_structure` (its
//!   tasks and DATA and CONTROL edges) and, when the plan's module has one,
//!   a `documentation` facet from its docstring; its inputs and outputs are
//!   the assets its tasks read and write;
//! - a JobEvent of each task job `DAG.TASK` with `jobType`, the same
//!   `rflow_task` facet as its run events and, when its function has one, a
//!   `documentation` facet from its docstring. Its inputs are the value
//!   datasets of its DATA edges and the assets it reads; its outputs are its
//!   declared slots (a slot that materializes a declared asset is that
//!   asset) and the assets it writes.
//!
//! and per asset of the plan's structure (each asset a task binds, and each
//! asset a task produces that declares a description, owners, tags or its
//! physical dataset) and plan revision, exactly one DatasetEvent of the
//! asset, named by its key in the job namespace `rflow://ID`, or by its
//! declared physical dataset with the key as a symlink ([`asset_event`],
//! [`super::physical`]): the `rflow_asset` facet (its declared roles and the
//! task parameters bound to it) and, for what its declaration says about
//! it (R32-G07), the standard `documentation`, `ownership` and `tags`
//! dataset facets ([`descriptive_facets`]). A field it does not declare
//! is absent.
//!
//! A binding reads its asset unless it only says `write`; it writes the
//! asset when it says `write`. Declared `match`, `filter`, `order` and
//! `group` uses are the only column lineage: `columnLineage.dataset`
//! entries of type `INDIRECT` (subtype `JOIN`, `FILTER`, `SORT` or
//! `GROUP_BY`), each described as declared, on one output only where the
//! declaration names it: a written asset carries the uses of its own
//! binding, and the uses of read-only bindings go to the task's output when
//! it has exactly one. `fields` is always empty: no declaration says which
//! input column a value column comes from, so none is claimed. A plan
//! without uses has no column lineage.
//!
//! Each event's `eventTime` is the creation time of the first exported run
//! of its DAG and revision, so the events are a pure function of the
//! snapshot and replay byte-identically.
use super::physical;
use super::plan_facts;
use super::{
    Namespace, PRODUCER, Pending, Skip, UNAVAILABLE, dag, job_type, standard, task_facet, time,
};
use flow_engine::generation::FlowExports;
use flow_engine::structure::{AssetBinding, AssetStructure, Structure};
use flow_store::native_task::CatalogWorkspaceFacts;
use flow_store_api::EdgeKind;
use flow_store_api::read::Snapshot;
use serde_json::{Map, Value, json};
use std::collections::BTreeMap;

const JOB_EVENT: &str = "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/JobEvent";
const DATASET_EVENT: &str =
    "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/DatasetEvent";
const DOCUMENTATION: &str = "https://openlineage.io/spec/facets/1-1-0/DocumentationJobFacet.json#/$defs/DocumentationJobFacet";
const DATASET_DOCUMENTATION: &str = "https://openlineage.io/spec/facets/1-1-0/DocumentationDatasetFacet.json#/$defs/DocumentationDatasetFacet";
const OWNERSHIP: &str = "https://openlineage.io/spec/facets/1-0-1/OwnershipDatasetFacet.json#/$defs/OwnershipDatasetFacet";
const TAGS: &str =
    "https://openlineage.io/spec/facets/1-0-0/TagsDatasetFacet.json#/$defs/TagsDatasetFacet";
const COLUMN_LINEAGE: &str = "https://openlineage.io/spec/facets/1-2-0/ColumnLineageDatasetFacet.json#/$defs/ColumnLineageDatasetFacet";
/// `schemas/openlineage/RflowStructureJobFacet-1-0-0.json`.
pub(crate) const RFLOW_STRUCTURE: &str =
    "urn:rustflow:openlineage:facet:rflow_structure:1-0-0#/$defs/RflowStructureJobFacet";
/// `schemas/openlineage/RflowAssetDatasetFacet-1-0-0.json`.
pub(crate) const RFLOW_ASSET: &str =
    "urn:rustflow:openlineage:facet:rflow_asset:1-0-0#/$defs/RflowAssetDatasetFacet";

/// The standard job facet of a task's source text
/// (`generate.source-in-exports`).
const SOURCE_CODE: &str =
    "https://openlineage.io/spec/facets/1-0-1/SourceCodeJobFacet.json#/$defs/SourceCodeJobFacet";

/// What one `(DAG, plan revision)` of the exported runs declares, and what
/// its runs' flows let out of it.
struct Pair {
    source: &'static str,
    /// The first run's creation time: the events' `eventTime`.
    at: i64,
    /// Some run's flow keeps `job` events.
    jobs: bool,
    /// Some run's flow keeps `dataset` events.
    datasets: bool,
    /// Task source is exported: asked for, and no run's flow leaves it out.
    code: bool,
}

/// The `Uses` clauses that influence a whole output, with their standard
/// `INDIRECT` subtype, in clause order.
const INDIRECT: [(&str, &str); 4] = [
    ("filter", "FILTER"),
    ("group", "GROUP_BY"),
    ("match", "JOIN"),
    ("order", "SORT"),
];
/// The value of a tag declared as a key alone, as the tags facet's example.
const KEY_ONLY: &str = "true";

/// The declared events of the plan revisions of `snapshot`'s runs (or of
/// `run` alone), unordered: each with its event time and a stable key.
pub(super) fn events(
    snapshot: &Snapshot,
    facts: &CatalogWorkspaceFacts,
    ns: &Namespace,
    run: Option<&str>,
    flows: &FlowExports,
    with_source: bool,
) -> Result<Vec<Pending>, flow_model::Error> {
    let plans = plan_facts::plans(snapshot)?;
    // (DAG, revision) to its DAG source, first run's creation time and what
    // its runs' flows let out.
    let mut pairs: BTreeMap<(&str, &str), Pair> = BTreeMap::new();
    for r in snapshot
        .runs
        .iter()
        .filter(|r| run.is_none_or(|run| r.run == run))
    {
        let (name, source) = dag(facts, r);
        let flow = flows.of(r.flow.as_deref());
        let at = pairs.entry((name, r.revision.as_str())).or_insert(Pair {
            source,
            at: r.created_at_ms,
            jobs: false,
            datasets: false,
            code: with_source,
        });
        at.at = at.at.min(r.created_at_ms);
        at.jobs |= flow.emits("job");
        at.datasets |= flow.emits("dataset");
        // Only reduces: one run of a flow without source hides it.
        at.code &= !flow.no_source;
    }
    let jobs = ns.jobs();
    let mut out = Vec::new();
    // (asset, revision) to its first time and the jobs bound to it.
    let mut assets: BTreeMap<(&str, &str), (i64, Vec<Value>)> = BTreeMap::new();
    for (&(name, revision), pair) in &pairs {
        let &Pair {
            source,
            at,
            jobs: with_jobs,
            datasets: with_datasets,
            code: with_code,
        } = pair;
        let plan = plans.get(revision).ok_or(UNAVAILABLE)?;
        let structure = &plan.structure;
        let physical = physical::of(plan);
        let when = time(at)?;
        // Every asset of the structure has its DatasetEvent, bound or not.
        if with_datasets {
            for key in structure.assets.keys() {
                assets
                    .entry((key.as_str(), revision))
                    .or_insert((at, Vec::new()));
            }
        }
        let mut dag_inputs: Vec<Value> = Vec::new();
        let mut dag_outputs: Vec<Value> = Vec::new();
        let mut edges = Vec::new();
        for (n, spec) in plan.tasks.iter().enumerate() {
            let task = spec.task.as_str();
            let job = format!("{name}.{task}");
            for edge in &spec.after {
                let mut e = Map::new();
                e.insert("from".into(), json!(edge.predecessor));
                e.insert("to".into(), json!(task));
                e.insert(
                    "kind".into(),
                    json!(if edge.kind == EdgeKind::Data {
                        "data"
                    } else {
                        "control"
                    }),
                );
                if let Some(parameter) = &edge.parameter {
                    e.insert("parameter".into(), json!(parameter));
                }
                if let Some(slot) = &edge.slot {
                    e.insert("slot".into(), json!(slot));
                }
                e.insert("optional".into(), json!(edge.optional));
                edges.push(Value::Object(e));
            }
            // DATA inputs once each, as the run events name them.
            let mut inputs: Vec<Value> = Vec::new();
            for edge in spec.after.iter().filter(|e| e.kind == EdgeKind::Data) {
                let slot = edge.slot.as_deref().unwrap_or_default();
                let value = format!("{name}/{}/{slot}", edge.predecessor);
                if !inputs.iter().any(|d| d["name"] == value.as_str()) {
                    inputs.push(json!({"namespace":ns.values(),"name":value}));
                }
            }
            // A slot that materializes a declared asset (G-04) is the
            // asset's dataset, as its run event names it.
            let recorded = plan.assets.get(task);
            let mut outputs: Vec<(Value, Vec<Value>)> = Vec::new();
            for slot in &spec.outputs {
                match recorded.and_then(|a| a.asset_of(&slot.slot)) {
                    Some(key) => {
                        let asset = json!({"namespace":ns.assets(),"name":key});
                        push_once(&mut dag_outputs, &asset);
                        outputs.push((asset, Vec::new()));
                    }
                    None => {
                        let value = format!("{name}/{task}/{}", slot.slot);
                        outputs.push((json!({"namespace":ns.values(),"name":value}), Vec::new()));
                    }
                }
            }
            // Asset input ports (R32-M4-01): each asset read once, with
            // its domain and every port's mapping and missing policy.
            let ports = plan.partitions.ports.get(task);
            let mut port_assets: BTreeMap<&str, Vec<Value>> = BTreeMap::new();
            for port in ports.into_iter().flat_map(|p| &p.inputs) {
                port_assets.entry(&port.asset).or_default().push(json!({
                    "parameter":port.parameter,
                    "mapping":port.mapping.as_ref().map_or("inferred", |m| m.kind()),
                    "missing":port.missing}));
            }
            for (asset, declared) in port_assets {
                let dataset = json!({"namespace":ns.assets(),"name":asset});
                push_once(&mut dag_inputs, &dataset);
                let facet = declared_slices(plan, asset, declared);
                match inputs.iter_mut().find(|d| {
                    (&d["namespace"], &d["name"]) == (&dataset["namespace"], &dataset["name"])
                }) {
                    Some(existing) => existing["facets"]["rflow_slices"] = facet,
                    None => inputs.push(json!({"namespace":ns.assets(),"name":asset,
                        "facets":{"rflow_slices":facet}})),
                }
            }
            // A partitioned output names its domain and its port.
            for (dataset, _) in &mut outputs {
                let Some(asset) = dataset["name"].as_str().map(str::to_owned) else {
                    continue;
                };
                if dataset["namespace"] != ns.assets().as_str()
                    || !plan.partitions.assets.contains_key(&asset)
                {
                    continue;
                }
                let port = ports.and_then(|p| p.outputs.get(&asset));
                let mut declared = json!({"mapping":port
                    .and_then(|p| p.mapping.as_ref())
                    .map_or("inferred", |m| m.kind())});
                if port.is_some_and(|p| p.reported) {
                    declared["reported"] = json!(true);
                }
                dataset["facets"] =
                    json!({"rflow_slices":declared_slices(plan, &asset, vec![declared])});
            }
            let mut read_only = Vec::new();
            for binding in structure.of(task) {
                let asset = json!({"namespace":ns.assets(),"name":binding.asset});
                let writes = binding.uses.contains_key("write");
                let influences = influences(ns, structure, binding);
                if !writes || INDIRECT.iter().any(|(c, _)| binding.uses.contains_key(*c)) {
                    push_once(&mut inputs, &asset);
                    push_once(&mut dag_inputs, &asset);
                }
                if writes {
                    push_once(&mut dag_outputs, &asset);
                    outputs.push((asset, influences));
                } else {
                    read_only.extend(influences);
                }
                let mut bound = json!({"job":job,"parameter":binding.parameter,
                    "usesOrigin":binding.uses_origin.as_str()});
                if !binding.uses.is_empty() {
                    bound["uses"] = json!(binding.uses);
                }
                if with_datasets {
                    assets
                        .entry((binding.asset.as_str(), revision))
                        .or_insert((at, Vec::new()))
                        .1
                        .push(bound);
                }
            }
            if let [(_, influences)] = outputs.as_mut_slice() {
                for entry in read_only {
                    merge(influences, entry);
                }
            }
            let outputs: Vec<Value> = outputs
                .into_iter()
                .map(|(mut dataset, influences)| {
                    if !influences.is_empty() {
                        dataset["facets"]["columnLineage"] =
                            standard(COLUMN_LINEAGE, json!({"fields":{},"dataset":influences}));
                    }
                    dataset
                })
                .collect();
            let mut facets = json!({"jobType":job_type("TASK"),
                "rflow_task":task_facet((name, source), revision, task,
                    facts.task(revision, task))});
            if let Some(text) = facts
                .task(revision, task)
                .and_then(|t| t.description.as_ref())
            {
                facets["documentation"] = documentation(text);
            }
            if let Some(text) = facts
                .task(revision, task)
                .filter(|_| with_code)
                .and_then(|t| t.source.as_ref())
            {
                facets["sourceCode"] =
                    standard(SOURCE_CODE, json!({"language":"python","sourceCode":text}));
            }
            let mut event = json!({"eventTime":when,"producer":PRODUCER,"schemaURL":JOB_EVENT,
                "job":{"namespace":jobs,"name":job,"facets":facets}});
            if !inputs.is_empty() {
                event["inputs"] = json!(inputs);
            }
            if !outputs.is_empty() {
                event["outputs"] = json!(outputs);
            }
            physical::rename(&mut event, &ns.assets(), &physical);
            if with_jobs {
                out.push((
                    at,
                    format!("{name}\0{revision}\0{:06}", n + 1),
                    event,
                    Skip::Static("JobEvent", job),
                ));
            }
        }
        let mut facets = json!({"jobType":job_type("DAG"),
            "rflow_structure":standard(RFLOW_STRUCTURE, json!({"level":"declared","dag":name,
                "dagSource":source,"planRevision":revision,
                "tasks":plan.tasks.iter().map(|t| t.task.as_str()).collect::<Vec<_>>(),
                "edges":edges}))});
        if let Some(text) = plan_facts::module_description(plan) {
            facets["documentation"] = documentation(&text);
        }
        let mut event = json!({"eventTime":when,"producer":PRODUCER,"schemaURL":JOB_EVENT,
            "job":{"namespace":jobs,"name":name,"facets":facets}});
        if !dag_inputs.is_empty() {
            event["inputs"] = json!(dag_inputs);
        }
        if !dag_outputs.is_empty() {
            event["outputs"] = json!(dag_outputs);
        }
        physical::rename(&mut event, &ns.assets(), &physical);
        if with_jobs {
            out.push((
                at,
                format!("{name}\0{revision}\0{:06}", 0),
                event,
                Skip::Static("JobEvent", name.to_owned()),
            ));
        }
    }
    for ((key, revision), (at, bound)) in assets {
        let plan = plans.get(revision).ok_or(UNAVAILABLE)?;
        let asset = plan.structure.assets.get(key);
        let mut declared = Map::new();
        declared.insert(
            "roles".into(),
            asset.map(|a| json!(a.roles)).unwrap_or_else(|| json!({})),
        );
        declared.insert("bindings".into(), Value::Array(bound));
        let facets = asset.map(descriptive_facets).unwrap_or_default();
        let mut event = asset_event(&ns.assets(), key, revision, at, facets, declared)?;
        physical::rename(&mut event, &ns.assets(), &physical::of(plan));
        out.push((
            at,
            format!("\u{10ffff}{key}\0{revision}"),
            event,
            Skip::Static("DatasetEvent", key.to_owned()),
        ));
    }
    Ok(out)
}

/// The standard facets of what an asset declares about itself: empty when
/// it declares no description, owner or tag.
pub(crate) fn descriptive_facets(asset: &AssetStructure) -> Map<String, Value> {
    let mut facets = Map::new();
    if let Some(description) = &asset.description {
        facets.insert(
            "documentation".into(),
            standard(
                DATASET_DOCUMENTATION,
                json!({"description":description,"contentType":"text/plain"}),
            ),
        );
    }
    if !asset.owners.is_empty() {
        let owners: Vec<Value> = asset
            .owners
            .iter()
            .map(|owner| match &owner.kind {
                Some(kind) => json!({"name":owner.name,"type":kind}),
                None => json!({"name":owner.name}),
            })
            .collect();
        facets.insert(
            "ownership".into(),
            standard(OWNERSHIP, json!({"owners":owners})),
        );
    }
    if !asset.tags.is_empty() {
        let tags: Vec<Value> = asset
            .tags
            .iter()
            .map(|tag| {
                json!({"key":tag.key,"value":tag.value.as_deref().unwrap_or(KEY_ONLY),
                    "source":"declared"})
            })
            .collect();
        facets.insert("tags".into(), standard(TAGS, json!({"tags":tags})));
    }
    facets
}

/// The one `DatasetEvent` of the asset `key` as plan `revision` declares
/// it, at `at`: `facets` plus the `rflow_asset` facet (`level`, `asset`,
/// `planRevision` and the `declared` fields, such as its roles and
/// bindings). Every further per-asset facet is added here, never emitted
/// as a second event.
pub(crate) fn asset_event(
    namespace: &str,
    key: &str,
    revision: &str,
    at: i64,
    mut facets: Map<String, Value>,
    declared: Map<String, Value>,
) -> Result<Value, flow_model::Error> {
    let mut body = Map::new();
    body.insert("level".into(), json!("declared"));
    body.insert("asset".into(), json!(key));
    body.insert("planRevision".into(), json!(revision));
    body.extend(declared);
    facets.insert(
        "rflow_asset".into(),
        standard(RFLOW_ASSET, Value::Object(body)),
    );
    Ok(
        json!({"eventTime":time(at)?,"producer":PRODUCER,"schemaURL":DATASET_EVENT,
        "dataset":{"namespace":namespace,"name":key,"facets":facets}}),
    )
}

/// The declared `rflow_slices` facet of `asset` in `plan`: its domain and
/// the `ports` that read or write it.
fn declared_slices(plan: &flow_engine::PlanSpec, asset: &str, ports: Vec<Value>) -> Value {
    let mut body = json!({"level":"declared","asset":asset,"ports":ports});
    if let Some(bound) = plan.partitions.assets.get(asset) {
        body["domain"] = json!(bound.domain);
    }
    standard(super::slices::RFLOW_SLICES, body)
}

/// The standard `documentation` job facet of a docstring.
fn documentation(text: &str) -> Value {
    standard(
        DOCUMENTATION,
        json!({"description":text,"contentType":"text/plain"}),
    )
}

/// Add `dataset` unless one of the same namespace and name is there.
fn push_once(datasets: &mut Vec<Value>, dataset: &Value) {
    let same =
        |d: &Value| (&d["namespace"], &d["name"]) == (&dataset["namespace"], &dataset["name"]);
    if !datasets.iter().any(same) {
        datasets.push(dataset.clone());
    }
}

/// The declared `INDIRECT` influences of one binding: one entry per column
/// of each role its `match`, `filter`, `order` and `group` uses name.
fn influences(ns: &Namespace, structure: &Structure, binding: &AssetBinding) -> Vec<Value> {
    let roles = structure.assets.get(&binding.asset).map(|a| &a.roles);
    let mut entries = Vec::new();
    for (clause, subtype) in INDIRECT {
        for role in binding.uses.get(clause).into_iter().flatten() {
            for column in roles.and_then(|r| r.get(role)).into_iter().flatten() {
                merge(
                    &mut entries,
                    json!({"namespace":ns.assets(),"name":binding.asset,"field":column,
                        "transformations":[{"type":"INDIRECT","subtype":subtype,
                            "description":format!("declared: Uses({clause}={role})"),
                            "masking":false}]}),
                );
            }
        }
    }
    entries
}

/// Add one influence entry, joining an existing entry of the same field.
fn merge(entries: &mut Vec<Value>, entry: Value) {
    let same = |e: &&mut Value| {
        (&e["namespace"], &e["name"], &e["field"])
            == (&entry["namespace"], &entry["name"], &entry["field"])
    };
    match entries.iter_mut().find(same) {
        Some(existing) => {
            for t in entry["transformations"].as_array().into_iter().flatten() {
                if let Some(list) = existing["transformations"].as_array_mut()
                    && !list.contains(t)
                {
                    list.push(t.clone());
                }
            }
        }
        None => entries.push(entry),
    }
}
