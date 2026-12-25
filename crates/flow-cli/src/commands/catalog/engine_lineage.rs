//! Native engine runs as standard OpenLineage 2-0-2 run events.
//!
//! A deterministic function of one v2 reader snapshot and of the facts
//! [`plan_facts::facts`] derives from it (no second store reader). Each
//! attempt is an OpenLineage run (`START`, then `COMPLETE`, `FAIL` or
//! `ABORT` once its dispatch ended) of the job `DAG.TASK`, whose parent and
//! root is the RustFlow run of the job `DAG` (`START`, and a terminal event
//! once every invocation is terminal). `DAG` is the run's registered flow,
//! else its plan's module, else (a plan without code) the run ID. Named
//! DATA inputs and accepted output slots are the value datasets
//! `DAG/TASK/SLOT`, with the value's digest as their `version`.
//!
//! Jobs and value datasets live in the deployment's [`Namespace`], derived
//! from the deployment row's namespace and its first incarnation: stable
//! across activations and restored copies, different for two deployments
//! even when they share a namespace word, and revealing neither. Run IDs
//! are derived from the same identity and the native IDs, so replaying the
//! same snapshot produces byte-identical events and a consumer deduplicates
//! a replay by (runId, eventType, eventTime).
//!
//! Facets: `jobType` (`BATCH`, `RFLOW`, `DAG` or `TASK`) on every job,
//! `parent` with `root` on every attempt, `errorMessage` on a failure, and
//! `version` on every value dataset; the RustFlow facets `rflow_task` (job,
//! `declared`: what the plan states) and `rflow_attempt` (run, `observed`:
//! the attempt the deployment recorded, with its inputs `supplied` and its
//! outputs `accepted`). Each RustFlow facet's `_schemaURL` names a
//! versioned schema in `schemas/openlineage/`; `producer` is
//! [`PRODUCER`], versioned with the product. No host name, local path,
//! parameter value or value byte is emitted.
//!
//! Every event is checked by the same standard parser that ingests
//! OpenLineage before it is returned, under [`MAX_EVENT_BYTES`]. The only
//! free text is the failure: by default a `FAIL` event's `errorMessage`
//! carries the failure class alone; with [`Options::failure_messages`] it
//! carries the worker's redacted message, cut to
//! `MAX_FAILURE_MESSAGE_BYTES` with a ` [truncated]` marker. An event that
//! still exceeds the bound is not returned: it is listed in
//! [`Export::skipped`] and every other event is exported.
//!
//! Beside the run events, [`declared::events`] states the plan itself as
//! static JobEvents and DatasetEvents ([`Export::declared`]).
use super::plan_facts;
use super::workspace::instant;
use flow_model::identity;
use flow_model::native_lifecycle::{bound_failure, failure_class};
use flow_model::native_task::OutcomeStatus;
use flow_model::observation::{Budget, event::parse_standard};
use flow_store::native_task::{CatalogWorkspaceFacts, CatalogWorkspaceTask};
use flow_store_api::read::Snapshot;
use flow_store_api::{AttemptState, EdgeKind, InvocationState};
use serde_json::{Map, Value, json};

mod declared;

const UNAVAILABLE: flow_model::Error = flow_model::Error("CATALOG_SELECTION_UNAVAILABLE");
/// The producer of every event and facet, versioned with the product.
pub(crate) const PRODUCER: &str = concat!("urn:rustflow:flow-engine:", env!("CARGO_PKG_VERSION"));
const SCHEMA: &str = "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent";
const PARENT: &str =
    "https://openlineage.io/spec/facets/1-1-0/ParentRunFacet.json#/$defs/ParentRunFacet";
const ERROR: &str = "https://openlineage.io/spec/facets/1-0-1/ErrorMessageRunFacet.json#/$defs/ErrorMessageRunFacet";
const JOB_TYPE: &str =
    "https://openlineage.io/spec/facets/2-0-3/JobTypeJobFacet.json#/$defs/JobTypeJobFacet";
const VERSION: &str = "https://openlineage.io/spec/facets/1-0-1/DatasetVersionDatasetFacet.json#/$defs/DatasetVersionDatasetFacet";
/// `schemas/openlineage/RflowAttemptRunFacet-1-0-0.json`.
pub(crate) const RFLOW_ATTEMPT: &str =
    "urn:rustflow:openlineage:facet:rflow_attempt:1-0-0#/$defs/RflowAttemptRunFacet";
/// `schemas/openlineage/RflowTaskJobFacet-1-0-0.json`.
pub(crate) const RFLOW_TASK: &str =
    "urn:rustflow:openlineage:facet:rflow_task:1-0-0#/$defs/RflowTaskJobFacet";

/// Largest compact event the export emits, in bytes. Sized for emitted
/// events, not ingested ones: a task attempt with 64 DATA inputs and 64
/// outputs under 128-byte DAG, task and slot names, each with its version
/// and declared in `rflow_task`, plus a bounded failure message, stays
/// under it with room to spare (`a_wide_attempt_stays_under_the_event_bound`).
/// An event above it is skipped with reason `EVENT_TOO_LARGE`.
pub(crate) const MAX_EVENT_BYTES: usize = 256 * 1024;

/// What the export publishes beyond the default.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Options {
    /// Carry the worker's redacted failure message in `errorMessage`
    /// instead of the failure class alone.
    pub failure_messages: bool,
}

/// The exported events, and the events left out with the reason.
#[derive(Debug, Default)]
pub(crate) struct Export {
    /// The namespace of every job and value dataset.
    pub namespace: Namespace,
    /// The declared layer: a JobEvent per DAG and per task of each plan
    /// revision the exported runs used, and a DatasetEvent per bound asset
    /// ([`declared::events`]).
    pub declared: Vec<Value>,
    /// The run events.
    pub events: Vec<Value>,
    /// `{run, task, attempt, eventType, eventTime, bytes, reason}` per
    /// skipped run event, in event order; `task` and `attempt` are `null`
    /// for a RustFlow run's own events. A skipped declared event is
    /// `{event: "JobEvent" | "DatasetEvent", name, eventTime, bytes,
    /// reason}`, listed before the run events.
    pub skipped: Vec<Value>,
}

/// A deployment's OpenLineage identity: `rflow://ID` for its jobs and
/// `rflow-value://ID` for its value datasets, where `ID` is 32 hexadecimal
/// digits of SHA-256 over `rustflow/openlineage-namespace/v1`, the
/// deployment row's namespace and its first incarnation.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Namespace {
    pub id: String,
}

impl Namespace {
    pub(crate) fn of(snapshot: &Snapshot) -> Self {
        let text = format!(
            "rustflow/openlineage-namespace/v1\0{}\0{}",
            snapshot.deployment.namespace, snapshot.origin
        );
        Self {
            id: identity::hex(&identity::sha256_bytes(text.as_bytes())[..16]),
        }
    }

    pub(crate) fn jobs(&self) -> String {
        format!("rflow://{}", self.id)
    }

    pub(crate) fn values(&self) -> String {
        format!("rflow-value://{}", self.id)
    }

    /// The namespace of bound assets, named by their asset key: the job
    /// namespace (OpenLineage identifies jobs and datasets separately).
    pub(crate) fn assets(&self) -> String {
        self.jobs()
    }
}

/// A UUID-shaped run ID (version 8, RFC 9562 variant) from native IDs.
fn run_id(parts: &[&str]) -> String {
    let mut text = String::from("rustflow/openlineage-run/v2");
    for part in parts {
        text.push('\0');
        text.push_str(part);
    }
    let mut b = identity::sha256_bytes(text.as_bytes());
    b[6] = (b[6] & 0x0f) | 0x80;
    b[8] = (b[8] & 0x3f) | 0x80;
    let h = identity::hex(&b[..16]);
    format!(
        "{}-{}-{}-{}-{}",
        &h[..8],
        &h[8..12],
        &h[12..16],
        &h[16..20],
        &h[20..32]
    )
}

fn time(ms: i64) -> Result<String, flow_model::Error> {
    instant(u64::try_from(ms).map_err(|_| UNAVAILABLE)?).map_err(|_| UNAVAILABLE)
}

/// `(namespace, declared, events, skipped)`.
pub(crate) type Exported = (String, Vec<Value>, Vec<Value>, Vec<Value>);

/// [`events`] as the installed reader calls it: `(namespace, declared,
/// events, skipped)`.
#[allow(dead_code, reason = "installed flow-local entry point")]
pub(crate) fn export(
    snapshot: &Snapshot,
    run: Option<&str>,
    failure_messages: bool,
) -> Result<Exported, flow_model::Error> {
    let export = events(snapshot, run, Options { failure_messages })?;
    Ok((
        export.namespace.jobs(),
        export.declared,
        export.events,
        export.skipped,
    ))
}

/// The `errorMessage` text of a failed attempt: the failure class, or with
/// `messages` the bounded redacted text (`Class: message`).
fn error_message(text: Option<&str>, messages: bool) -> String {
    match text {
        Some(text) if messages => bound_failure(text).into_owned(),
        Some(text) => failure_class(text).to_owned(),
        None => "failed".into(),
    }
}

/// A standard facet with its producer and schema.
fn standard(schema: &str, body: Value) -> Value {
    let mut facet = json!({"_producer":PRODUCER,"_schemaURL":schema});
    if let (Some(facet), Value::Object(body)) = (facet.as_object_mut(), body) {
        facet.extend(body);
    }
    facet
}

/// The `jobType` facet of a DAG or a task job.
fn job_type(kind: &str) -> Value {
    standard(
        JOB_TYPE,
        json!({"processingType":"BATCH","integration":"RFLOW","jobType":kind}),
    )
}

/// The DAG name of a run and where it came from: `flow` (the registered
/// flow), `module` (the plan's code module) or `run` (neither is recorded).
fn dag<'a>(
    facts: &'a CatalogWorkspaceFacts,
    run: &'a flow_store_api::RunRow,
) -> (&'a str, &'static str) {
    match (&run.flow, facts.run_jobs.get(&run.run)) {
        (Some(flow), _) => (flow, "flow"),
        (None, Some(module)) => (module, "module"),
        (None, None) => (&run.run, "run"),
    }
}

/// The `rflow_task` job facet: what the run's plan revision declares for
/// the task.
fn task_facet(
    dag: (&str, &str),
    revision: &str,
    task: &str,
    declared: Option<&CatalogWorkspaceTask>,
) -> Value {
    let mut body = Map::new();
    body.insert("level".into(), json!("declared"));
    body.insert("dag".into(), json!(dag.0));
    body.insert("dagSource".into(), json!(dag.1));
    body.insert("task".into(), json!(task));
    body.insert("planRevision".into(), json!(revision));
    if let Some(declared) = declared {
        if let Some(code) = &declared.code {
            let mut location = Map::new();
            location.insert("kind".into(), json!(code.kind));
            location.insert("module".into(), json!(code.module));
            location.insert("function".into(), json!(code.function));
            if let Some(file) = &code.file {
                location.insert("file".into(), json!(file));
            }
            if let Some(line) = code.line {
                location.insert("line".into(), json!(line));
            }
            if let Some(bundle) = &code.bundle {
                location.insert("bundle".into(), json!(bundle));
            }
            body.insert("code".into(), Value::Object(location));
        }
        if let Some(policy) = &declared.retry_policy {
            body.insert("retryPolicy".into(), policy.clone());
        }
        body.insert(
            "inputs".into(),
            declared
                .inputs
                .iter()
                .map(|i| {
                    let mut input = json!({"parameter":i.parameter,"task":i.task,
                        "optional":i.optional});
                    if let Some(slot) = &i.slot {
                        input["slot"] = json!(slot);
                    }
                    input
                })
                .collect(),
        );
        body.insert(
            "outputs".into(),
            declared
                .outputs
                .iter()
                .map(|o| {
                    let mut output = json!({"slot":o.slot,"required":o.required});
                    if let Some(codec) = &o.codec {
                        output["codec"] = json!(codec);
                    }
                    output
                })
                .collect(),
        );
    }
    standard(RFLOW_TASK, Value::Object(body))
}

/// A value dataset, with its `version` when the value's digest is known.
fn value_dataset(namespace: &str, name: String, digest: Option<&str>) -> Value {
    let mut dataset = json!({"namespace":namespace,"name":name});
    if let Some(digest) = digest {
        dataset["facets"] = json!({"version":standard(VERSION, json!({"datasetVersion":digest}))});
    }
    dataset
}

/// The run events of one native run (or of every run in the snapshot when
/// `run` is `None`), ordered by event time and then by a stable key, and
/// the declared events of the plan revisions those runs used.
pub(crate) fn events(
    snapshot: &Snapshot,
    run: Option<&str>,
    options: Options,
) -> Result<Export, flow_model::Error> {
    let facts = plan_facts::facts(snapshot)?;
    let ns = Namespace::of(snapshot);
    let namespace = ns.jobs();
    let datasets = ns.values();
    let mut out: Vec<Pending> = Vec::new();
    for r in snapshot
        .runs
        .iter()
        .filter(|r| run.is_none_or(|run| r.run == run))
    {
        let dag = dag(&facts, r);
        let parent_id = run_id(&[&ns.id, &r.run]);
        let parent_job = json!({"namespace":namespace,"name":dag.0});
        let invocations: Vec<_> = snapshot
            .invocations
            .iter()
            .filter(|i| i.id.run == r.run)
            .collect();
        let event = |kind: &str,
                     at: i64,
                     run: Value,
                     job: Value,
                     io: (Value, Value)|
         -> Result<Value, flow_model::Error> {
            let mut e = json!({"eventType":kind,"eventTime":time(at)?,"run":run,"job":job,
                "producer":PRODUCER,"schemaURL":SCHEMA});
            if !io.0.is_null() {
                e["inputs"] = io.0;
            }
            if !io.1.is_null() {
                e["outputs"] = io.1;
            }
            Ok(e)
        };
        let none = || (Value::Null, Value::Null);
        let dag_job = json!({"namespace":namespace,"name":dag.0,
            "facets":{"jobType":job_type("DAG")}});
        out.push((
            r.created_at_ms,
            format!("{}\0", r.run),
            event(
                "START",
                r.created_at_ms,
                json!({"runId":parent_id}),
                dag_job.clone(),
                none(),
            )?,
            Skip::Run([json!(r.run), Value::Null, Value::Null]),
        ));
        if r.sealed && invocations.iter().all(|i| i.state.is_terminal()) {
            let ended = snapshot
                .attempts
                .iter()
                .filter(|a| a.invocation.run == r.run)
                .filter_map(|a| a.ended_at_ms)
                .max()
                .unwrap_or(r.created_at_ms);
            let kind = if invocations.iter().all(|i| {
                matches!(
                    i.state,
                    InvocationState::Succeeded | InvocationState::Skipped
                )
            }) {
                "COMPLETE"
            } else if invocations
                .iter()
                .any(|i| i.state == InvocationState::Cancelled)
            {
                "ABORT"
            } else {
                "FAIL"
            };
            out.push((
                ended,
                format!("{}\u{10ffff}", r.run),
                event(
                    kind,
                    ended,
                    json!({"runId":parent_id}),
                    dag_job.clone(),
                    none(),
                )?,
                Skip::Run([json!(r.run), Value::Null, Value::Null]),
            ));
        }
        for i in &invocations {
            let task = i.id.task.as_str();
            let job = json!({"namespace":namespace,"name":format!("{}.{task}", dag.0),
                "facets":{"jobType":job_type("TASK"),
                    "rflow_task":task_facet(dag, &i.id.revision, task,
                        facts.task(&i.id.revision, task))}});
            let accepted = snapshot.acceptance(&r.run, task);
            // Each supplied value once, in edge order, with its version.
            let mut inputs: Vec<Value> = Vec::new();
            for e in snapshot
                .edges_into(&r.run, task)
                .iter()
                .filter(|e| e.kind == EdgeKind::Data)
            {
                let Some(producer) = snapshot
                    .acceptance(&r.run, &e.predecessor)
                    .filter(|a| a.status == OutcomeStatus::Succeeded)
                else {
                    continue;
                };
                let slot = e.slot.as_deref().unwrap_or_default();
                let name = format!("{}/{}/{slot}", dag.0, e.predecessor);
                if inputs.iter().any(|d| d["name"] == name.as_str()) {
                    continue;
                }
                let digest = facts
                    .values_of(&producer.commit)
                    .iter()
                    .find(|v| v.slot == slot)
                    .map(|v| v.digest.as_str());
                inputs.push(value_dataset(&datasets, name, digest));
            }
            let inputs = if inputs.is_empty() {
                Value::Null
            } else {
                json!(inputs)
            };
            for a in snapshot.attempts_of(&r.run, task) {
                let id = run_id(&[&ns.id, &a.id]);
                let facets = |extra: Option<(&str, Value)>, outputs: Option<&str>| {
                    let mut attempt = json!({"level":"observed","attempt":a.id,
                        "epoch":a.epoch,"state":a.state.as_str()});
                    if !inputs.is_null() {
                        attempt["inputs"] = json!({"level":"supplied"});
                    }
                    if let Some(commit) = outputs {
                        attempt["outputs"] = json!({"level":"accepted","commit":commit});
                    }
                    let mut f = json!({
                        "parent":standard(PARENT, json!({"run":{"runId":parent_id},
                            "job":parent_job,
                            "root":{"run":{"runId":parent_id},"job":parent_job}})),
                        "rflow_attempt":standard(RFLOW_ATTEMPT, attempt)});
                    if let Some((key, value)) = extra {
                        f[key] = value;
                    }
                    f
                };
                let key = format!("{}\0{task}\0{:020}", r.run, a.epoch);
                out.push((
                    a.started_at_ms,
                    format!("{key}\0start"),
                    event(
                        "START",
                        a.started_at_ms,
                        json!({"runId":id,"facets":facets(None, None)}),
                        job.clone(),
                        (inputs.clone(), Value::Null),
                    )?,
                    Skip::Run([json!(r.run), json!(task), json!(a.id)]),
                ));
                let Some(ended) = a.ended_at_ms else {
                    continue;
                };
                let this = accepted.filter(|c| c.attempt == a.id);
                let (kind, extra, outputs, commit) = match (a.state, this) {
                    (AttemptState::Succeeded, Some(c)) => {
                        let slots: Vec<Value> = facts
                            .values_of(&c.commit)
                            .iter()
                            .map(|v| {
                                value_dataset(
                                    &datasets,
                                    format!("{}/{task}/{}", dag.0, v.slot),
                                    Some(&v.digest),
                                )
                            })
                            .collect();
                        (
                            "COMPLETE",
                            None,
                            if slots.is_empty() {
                                Value::Null
                            } else {
                                json!(slots)
                            },
                            Some(c.commit.as_str()),
                        )
                    }
                    (AttemptState::Failed, _) => {
                        // The worker's redacted failure text, else the class.
                        let text = serde_json::from_slice::<
                            flow_model::native_lifecycle::AttemptReport,
                        >(&a.report)
                        .ok()
                        .and_then(|r| r.failure_message)
                        .or_else(|| a.failure_class.clone());
                        let message = error_message(text.as_deref(), options.failure_messages);
                        (
                            "FAIL",
                            Some((
                                "errorMessage",
                                standard(
                                    ERROR,
                                    json!({"message":message,"programmingLanguage":"python"}),
                                ),
                            )),
                            Value::Null,
                            None,
                        )
                    }
                    (AttemptState::Expired | AttemptState::Held, _) => {
                        ("ABORT", None, Value::Null, None)
                    }
                    _ => return Err(UNAVAILABLE),
                };
                out.push((
                    ended,
                    format!("{key}\0end"),
                    event(
                        kind,
                        ended,
                        json!({"runId":id,"facets":facets(extra, commit)}),
                        job.clone(),
                        (inputs.clone(), outputs),
                    )?,
                    Skip::Run([json!(r.run), json!(task), json!(a.id)]),
                ));
            }
        }
    }
    out.sort_by(|a, b| (a.0, &a.1).cmp(&(b.0, &b.1)));
    let mut statics = declared::events(snapshot, &facts, &ns, run)?;
    statics.sort_by(|a, b| (a.0, &a.1).cmp(&(b.0, &b.1)));
    let mut export = Export {
        namespace: ns,
        ..Export::default()
    };
    for (_, _, event, at) in statics {
        admit(&mut export, event, at, MAX_EVENT_BYTES)?;
    }
    for (_, _, event, at) in out {
        admit(&mut export, event, at, MAX_EVENT_BYTES)?;
    }
    Ok(export)
}

/// An event before ordering: (event time, stable key, event, what to say
/// if it is skipped).
type Pending = (i64, String, Value, Skip);

/// Who an event is, should it be skipped.
#[derive(Debug)]
enum Skip {
    /// A run event: [run, task, attempt].
    Run([Value; 3]),
    /// A declared event: its family and its job or dataset name.
    Static(&'static str, String),
}

/// Validate one emitted event within `limit` bytes: a larger one is
/// reported as skipped with its identity and size, never truncated. A
/// declared event joins [`Export::declared`], a run event
/// [`Export::events`].
fn admit(
    export: &mut Export,
    event: Value,
    at: Skip,
    limit: usize,
) -> Result<(), flow_model::Error> {
    let bytes = serde_json::to_vec(&event).map_err(|_| UNAVAILABLE)?;
    let mut budget = Budget::for_emitted(limit);
    match (parse_standard(&bytes, &mut budget), at) {
        (Ok(_), Skip::Run(_)) => export.events.push(event),
        (Ok(_), Skip::Static(..)) => export.declared.push(event),
        (Err(flow_model::Error("RESOURCE_LIMIT")), Skip::Run([run, task, attempt])) => {
            export.skipped.push(json!({
                "run":run,"task":task,"attempt":attempt,"eventType":event["eventType"],
                "eventTime":event["eventTime"],"bytes":bytes.len(),
                "reason":"EVENT_TOO_LARGE"}));
        }
        (Err(flow_model::Error("RESOURCE_LIMIT")), Skip::Static(family, name)) => {
            export.skipped.push(json!({
                "event":family,"name":name,"eventTime":event["eventTime"],
                "bytes":bytes.len(),"reason":"EVENT_TOO_LARGE"}));
        }
        (Err(error), _) => return Err(error),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn run_ids_are_uuid_shaped_and_stable() {
        let id = run_id(&["inc", "attempt"]);
        assert_eq!(id, run_id(&["inc", "attempt"]));
        assert_ne!(id, run_id(&["inc", "other"]));
        assert_eq!(id.len(), 36);
        assert_eq!(&id[14..15], "8");
    }

    #[test]
    fn an_oversized_event_is_skipped_with_a_diagnostic() {
        let mut export = Export::default();
        let at = || Skip::Run([json!("etl"), json!("wide"), json!(1)]);
        let event = json!({"eventType":"COMPLETE","eventTime":"2026-11-29T00:00:00.000Z",
            "run":{"runId":run_id(&["inc", "wide"])},"job":{"namespace":"n","name":"etl.wide"},
            "producer":PRODUCER,"schemaURL":SCHEMA,
            "inputs":(0..100).map(|n| json!({"namespace":"n","name":format!("input-{n:040}")}))
                .collect::<Vec<_>>()});
        admit(&mut export, event.clone(), at(), MAX_EVENT_BYTES).unwrap();
        admit(&mut export, event, at(), 1024).unwrap();
        assert_eq!(export.events.len(), 1);
        let skipped = &export.skipped[0];
        assert_eq!(
            (&skipped["task"], &skipped["eventType"], &skipped["reason"]),
            (
                &json!("wide"),
                &json!("COMPLETE"),
                &json!("EVENT_TOO_LARGE")
            )
        );
        assert!(skipped["bytes"].as_u64().unwrap() > 1024);
    }

    #[test]
    fn a_wide_attempt_stays_under_the_event_bound() {
        use flow_store::native_task::{
            CatalogWorkspaceCode, CatalogWorkspaceInput, CatalogWorkspaceOutput,
        };
        let name = |kind: &str, n: usize| format!("{kind}_{n:0>width$}", width = 127 - kind.len());
        let dag = name("dag", 0);
        let digest = format!("sha256:{}", "a".repeat(64));
        let dataset = |n: usize| {
            value_dataset(
                "rflow-value://0123456789abcdef0123456789abcdef",
                format!("{dag}/{}/{}", name("task", n), name("slot", n)),
                Some(&digest),
            )
        };
        let declared = CatalogWorkspaceTask {
            revision: digest.clone(),
            task: name("task", 99),
            code: Some(CatalogWorkspaceCode {
                kind: "python-bundle/1".into(),
                module: name("module", 0),
                function: name("task", 99),
                file: Some(format!("{}.py", name("module", 0))),
                line: Some(10_000),
                bundle: Some(digest.clone()),
            }),
            description: None,
            retry_policy: Some(json!({"max_retries":3,"delay_ms":500})),
            inputs: (0..64)
                .map(|n| CatalogWorkspaceInput {
                    parameter: name("param", n),
                    task: name("task", n),
                    slot: Some(name("slot", n)),
                    optional: false,
                })
                .collect(),
            outputs: (0..64)
                .map(|n| CatalogWorkspaceOutput {
                    slot: name("slot", n),
                    required: true,
                    codec: Some("default/1".into()),
                })
                .collect(),
        };
        let parent = json!({"namespace":"rflow://0123456789abcdef0123456789abcdef","name":dag});
        let event = json!({"eventType":"FAIL","eventTime":"2026-11-29T00:00:00.000Z",
            "run":{"runId":run_id(&["ns", "attempt"]),"facets":{
                "parent":standard(PARENT, json!({"run":{"runId":run_id(&["ns", "run"])},
                    "job":parent,"root":{"run":{"runId":run_id(&["ns", "run"])},"job":parent}})),
                "rflow_attempt":standard(RFLOW_ATTEMPT, json!({"level":"observed",
                    "attempt":digest,"epoch":1,"state":"failed","inputs":{"level":"supplied"},
                    "outputs":{"level":"accepted","commit":digest}})),
                "errorMessage":standard(ERROR, json!({"message":"x".repeat(1024),
                    "programmingLanguage":"python"}))}},
            "job":{"namespace":parent["namespace"],"name":format!("{dag}.{}", name("task", 99)),
                "facets":{"jobType":job_type("TASK"),
                    "rflow_task":task_facet((&dag, "flow"), &digest, &name("task", 99),
                        Some(&declared))}},
            "inputs":(0..64).map(dataset).collect::<Vec<_>>(),
            "outputs":(64..128).map(dataset).collect::<Vec<_>>(),
            "producer":PRODUCER,"schemaURL":SCHEMA});
        let bytes = serde_json::to_vec(&event).unwrap().len();
        assert!(bytes < MAX_EVENT_BYTES * 3 / 4, "{bytes} bytes");
        let mut export = Export::default();
        admit(
            &mut export,
            event,
            Skip::Run([json!("r"), json!("t"), json!("a")]),
            MAX_EVENT_BYTES,
        )
        .unwrap();
        assert_eq!(export.events.len(), 1);
    }

    #[test]
    fn failure_messages_are_class_only_unless_opted_in() {
        let long = format!("ValueError: {{'ssn': '123-45-6789'}} {}", "x".repeat(2000));
        assert_eq!(error_message(Some(&long), false), "ValueError");
        let opted = error_message(Some(&long), true);
        assert!(opted.len() <= 1024 && opted.ends_with(" [truncated]"));
        assert_eq!(error_message(None, true), "failed");
    }
}
