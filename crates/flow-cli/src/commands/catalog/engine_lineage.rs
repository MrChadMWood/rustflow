//! Native engine runs as standard OpenLineage 2-0-2 run events.
//!
//! A deterministic function of one v2 reader snapshot and of the facts
//! [`plan_facts::facts`] derives from it (no second store reader). Each
//! attempt is an OpenLineage run (`START`, then `COMPLETE`, `FAIL` or
//! `ABORT` once its dispatch ended) of the job `DAG.TASK`, except that an
//! attempt that ended as a checkpoint (`deferred`) ends no run: it and the
//! attempts that continue it are one run, under the first attempt's run ID,
//! whose terminal event is the last attempt's (`ABORT` at the checkpoint
//! when the invocation is cancelled while it waits). A task run's parent and
//! root is the RustFlow run of the job `DAG` (`START`, and a terminal event
//! once every invocation is terminal). `DAG` is the run's registered flow,
//! else its plan's module, else (a plan without code) the run ID. Named
//! DATA inputs and accepted output slots are the value datasets
//! `DAG/TASK/SLOT`, with the value's keyed version ID as their `version`.
//! An accepted output slot that materializes an asset (a recorded
//! `materialization`) is instead the asset's dataset, named by
//! its asset key in the assets namespace (the job namespace), with the
//! same keyed `version`, `outputStatistics` (the stored value's size) and
//! `rflow_materialization` (`accepted`: the commit, slot and every
//! declared check's verdict); its evaluated checks are also standard
//! `dataQualityAssertions` (`success` is `false` for a failed check; a
//! check that was not evaluated, `error` or `not_run`, has no assertion).
//! An asset a task only binds (structural columns) is never an output.
//! An asset whose declaration names its physical dataset is that dataset
//! instead, in every event of the plan revisions that declare it, with the
//! asset key as a `symlinks` identifier ([`physical`]).
//!
//! An output whose value the worker observed when it encoded it
//! ([`flow_engine::observed`]) also carries what was observed:
//! an `arrow/1` value the standard `schema` facet (field names and types)
//! and `outputStatistics.rowCount`, and every observed value the RustFlow
//! facet `rflow_schema` (`observed`: the format, the schema digest, each
//! field's nullability, or an `npy/1` value's dtype and shape). Nothing is
//! inferred: a `value/1` (JSON) output, or one under another codec, has
//! none of them.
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
//! outputs `accepted`), and on an attempt of an ordered or gated
//! invocation `rflow_gate` (`observed`: the stream units it occupies and
//! the retained decision that admitted the attempt's dispatch). Each
//! RustFlow facet's `_schemaURL` names a versioned schema in
//! `schemas/openlineage/`; `producer` is [`PRODUCER`], versioned with the
//! product. No host name, local path,
//! parameter value or value byte is emitted.
//!
//! Every event is checked by the same standard parser that ingests
//! OpenLineage before it is returned, under [`MAX_EVENT_BYTES`]. The only
//! free text is the failure: by default a `FAIL` event's `errorMessage`
//! carries the failure class alone; with [`Options::failure_messages`] it
//! carries the worker's redacted message, cut to
//! `MAX_FAILURE_MESSAGE_BYTES` with a ` [truncated]` marker. An event that
//! still exceeds the bound is not returned: it is listed in
//! [`Export::skipped`] and every other event is exported. With
//! [`Options::source`] (`generate.source-in-exports`) a declared task
//! JobEvent also carries the standard `sourceCode` facet: the function's
//! source text from the plan's source bundle, bounded.
//!
//! A registered flow's `generate.*` overrides reduce what is exported of
//! its runs ([`flow_engine::generation::FlowExports`]): with `lineage.emit:
//! false` none of its runs is exported, `lineage.events` narrows the
//! families of its runs' events (a declared event is exported while some
//! exported run of its plan revision keeps its family),
//! `failure-text.export: class` keeps their failure class alone, and
//! `source-in-exports: false` leaves out the source of a plan revision any
//! of its runs used.
//!
//! Beside the run events, [`declared::events`] states the plan itself as
//! static JobEvents and DatasetEvents ([`Export::declared`]).
use super::plan_facts;
use super::workspace::instant;
use flow_engine::automation::started::StartedBy;
use flow_engine::generation::{Export as GeneratedExport, FlowExports};
use flow_model::identity;
use flow_model::native_lifecycle::{bound_failure, failure_class};
use flow_model::native_task::OutcomeStatus;
use flow_model::observation::{Budget, event::parse_standard};
use flow_store::native_task::{CatalogWorkspaceFacts, CatalogWorkspaceTask};
use flow_store_api::read::Snapshot;
use flow_store_api::{AttemptRow, AttemptState, EdgeKind, InvocationState};
use serde_json::{Map, Value, json};

mod consumed;
mod declared;
mod physical;
mod slices;

const UNAVAILABLE: flow_model::Error = flow_model::Error("CATALOG_SELECTION_UNAVAILABLE");
/// An ended attempt in a state the export has no event for.
const UNEXPORTABLE: flow_model::Error = flow_model::Error("LINEAGE_ATTEMPT_UNEXPORTABLE");

/// Why [`events`] exported nothing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Failure {
    /// The snapshot or a plan it names cannot be read.
    Unavailable(flow_model::Error),
    /// An ended attempt whose state has no OpenLineage event.
    Unexportable {
        run: String,
        task: String,
        attempt: String,
        state: &'static str,
    },
}

impl From<flow_model::Error> for Failure {
    fn from(error: flow_model::Error) -> Self {
        Self::Unavailable(error)
    }
}

impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Unavailable(error) => write!(f, "{error}"),
            Self::Unexportable {
                run,
                task,
                attempt,
                state,
            } => write!(
                f,
                "{UNEXPORTABLE}: run {run}, task {task}: attempt {attempt} ended in state \
                 {state}, which has no OpenLineage event"
            ),
        }
    }
}

impl Failure {
    /// The command's error code. An unexportable attempt is named on
    /// standard error first: the code alone does not say which it is.
    fn reported(self) -> flow_model::Error {
        match self {
            Self::Unavailable(error) => error,
            Self::Unexportable { .. } => {
                eprintln!("rflow: {self}");
                UNEXPORTABLE
            }
        }
    }
}
/// The producer of every event and facet, versioned with the product.
pub(crate) const PRODUCER: &str = concat!("urn:rustflow:flow-engine:", env!("CARGO_PKG_VERSION"));
const SCHEMA: &str = "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent";
const PARENT: &str =
    "https://openlineage.io/spec/facets/1-1-0/ParentRunFacet.json#/$defs/ParentRunFacet";
const ERROR: &str = "https://openlineage.io/spec/facets/1-0-1/ErrorMessageRunFacet.json#/$defs/ErrorMessageRunFacet";
const JOB_TYPE: &str =
    "https://openlineage.io/spec/facets/2-0-3/JobTypeJobFacet.json#/$defs/JobTypeJobFacet";
const VERSION: &str = "https://openlineage.io/spec/facets/1-0-1/DatasetVersionDatasetFacet.json#/$defs/DatasetVersionDatasetFacet";
const OUTPUT_STATISTICS: &str = "https://openlineage.io/spec/facets/1-0-2/OutputStatisticsOutputDatasetFacet.json#/$defs/OutputStatisticsOutputDatasetFacet";
const ASSERTIONS: &str = "https://openlineage.io/spec/facets/1-0-2/DataQualityAssertionsDatasetFacet.json#/$defs/DataQualityAssertionsDatasetFacet";
/// `schemas/openlineage/RflowMaterializationDatasetFacet-1-0-0.json`.
pub(crate) const RFLOW_MATERIALIZATION: &str = "urn:rustflow:openlineage:facet:rflow_materialization:1-0-0#/$defs/RflowMaterializationDatasetFacet";
const SCHEMA_FACET: &str =
    "https://openlineage.io/spec/facets/1-2-0/SchemaDatasetFacet.json#/$defs/SchemaDatasetFacet";
/// `schemas/openlineage/RflowSchemaDatasetFacet-1-0-0.json`.
pub(crate) const RFLOW_SCHEMA: &str =
    "urn:rustflow:openlineage:facet:rflow_schema:1-0-0#/$defs/RflowSchemaDatasetFacet";
/// `schemas/openlineage/RflowAttemptRunFacet-1-0-0.json`.
pub(crate) const RFLOW_ATTEMPT: &str =
    "urn:rustflow:openlineage:facet:rflow_attempt:1-0-0#/$defs/RflowAttemptRunFacet";
/// The standard facet of a run that stands for a schedule tick.
const NOMINAL_TIME: &str =
    "https://openlineage.io/spec/facets/1-0-1/NominalTimeRunFacet.json#/$defs/NominalTimeRunFacet";
/// The RustFlow run facet naming the automation that started a run.
const RFLOW_TRIGGER: &str =
    "urn:rustflow:openlineage:facet:rflow_trigger:1-0-0#/$defs/RflowTriggerRunFacet";
/// `schemas/openlineage/RflowGateRunFacet-1-0-0.json`.
pub(crate) const RFLOW_GATE: &str =
    "urn:rustflow:openlineage:facet:rflow_gate:1-0-0#/$defs/RflowGateRunFacet";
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
    /// Export sensor and recovery evaluator runs too (`generate.lineage.
    /// include-evaluations`); by default they are left out.
    pub include_evaluations: bool,
    /// Carry each declared task's source text (`generate.source-in-exports`).
    pub source: bool,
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
    /// Every event in event order, exported or skipped, as durable
    /// emission reserves it.
    pub entries: Vec<Entry>,
}

/// One event of an [`Export`], for durable emission (`rflow lineage emit`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Entry {
    /// [`identity`] of the event.
    pub identity: String,
    /// `run`, `job` or `dataset` (`generate.lineage.events`).
    pub family: &'static str,
    /// The native run of a run event.
    pub run: Option<String>,
    /// The RustFlow run's terminal event: nothing more of the run follows.
    pub last: bool,
    /// Where it is.
    pub at: Place,
}

/// Where an [`Entry`]'s event is: exported as a run event or a declared
/// event, or skipped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Place {
    Event(usize),
    Declared(usize),
    Skipped(usize),
}

/// The event family of an OpenLineage event: a run event carries `run`, a
/// static job event `job` alone, a static dataset event `dataset`.
pub(crate) fn family(event: &Value) -> &'static str {
    if event.get("run").is_some() {
        "run"
    } else if event.get("job").is_some() {
        "job"
    } else {
        "dataset"
    }
}

/// The identity durable emission reserves an event by, as a digest: of
/// `(runId, eventType, eventTime)` for a run event (the key a consumer
/// deduplicates by), and of the job's or dataset's namespace and name with
/// the plan revision that declares it for a declared event, so each is
/// emitted once per plan revision. Its `eventTime` (the first exported run
/// of the revision) is not part of it: run retention may remove that run.
/// A replayed event has the same identity.
pub(crate) fn identity(event: &Value) -> String {
    let text = |value: &Value| value.as_str().unwrap_or_default().to_owned();
    let family = family(event);
    let parts = match family {
        "run" => [
            text(&event["run"]["runId"]),
            text(&event["eventType"]),
            text(&event["eventTime"]),
        ],
        other => [
            text(&event[other]["namespace"]),
            text(&event[other]["name"]),
            revision(&event[other]["facets"]),
        ],
    };
    let mut joined = format!("rustflow/lineage-event/v1\0{family}");
    for part in parts {
        joined.push('\0');
        joined.push_str(&part);
    }
    identity::blob_digest(joined.as_bytes())
}

/// The plan revision a declared event names: `planRevision` of its
/// `rflow_task`, `rflow_structure` or `rflow_asset` facet.
fn revision(facets: &Value) -> String {
    ["rflow_task", "rflow_structure", "rflow_asset"]
        .iter()
        .find_map(|facet| facets[*facet]["planRevision"].as_str())
        .unwrap_or_default()
        .to_owned()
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

    /// The namespace of assets, named by their asset key: the job namespace
    /// (OpenLineage identifies jobs and datasets separately). An asset that
    /// declares its physical dataset is named by it instead ([`physical`]).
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
    include_evaluations: bool,
    source: bool,
) -> Result<Exported, flow_model::Error> {
    let options = Options {
        failure_messages,
        include_evaluations,
        source,
    };
    let export = events(snapshot, run, options).map_err(Failure::reported)?;
    Ok((
        export.namespace.jobs(),
        export.declared,
        export.events,
        export.skipped,
    ))
}

/// One exported or skipped event for durable emission: `(identity,
/// family, run, last, event or skipped diagnostic)`.
type Emitted = (
    String,
    &'static str,
    Option<String>,
    bool,
    Result<Value, Value>,
);

/// Every event of a deployment snapshot as durable emission reserves it:
/// `(namespace, events)` in event order ([`Export::entries`]), except that
/// a run's terminal event follows every other event of its run. The store
/// reserves nothing more of a run once its terminal event is reserved, so
/// an event ordered after it (an attempt that started after the last one
/// ended) must not be left behind.
#[allow(dead_code, reason = "installed flow-local entry point")]
pub(crate) fn emission(
    snapshot: &Snapshot,
    failure_messages: bool,
    include_evaluations: bool,
    source: bool,
) -> Result<(String, Vec<Emitted>), flow_model::Error> {
    let options = Options {
        failure_messages,
        include_evaluations,
        source,
    };
    let export = events(snapshot, None, options).map_err(Failure::reported)?;
    let entries = terminal_last(&export.entries)
        .into_iter()
        .map(|entry| {
            let event = match entry.at {
                Place::Event(index) => Ok(export.events[index].clone()),
                Place::Declared(index) => Ok(export.declared[index].clone()),
                Place::Skipped(index) => Err(export.skipped[index].clone()),
            };
            (
                entry.identity.clone(),
                entry.family,
                entry.run.clone(),
                entry.last,
                event,
            )
        })
        .collect();
    Ok((export.namespace.jobs(), entries))
}

/// `entries` with each run's terminal entry moved after the final other
/// entry of its run; every other entry keeps its order.
fn terminal_last(entries: &[Entry]) -> Vec<&Entry> {
    let mut after: std::collections::BTreeMap<&str, usize> = std::collections::BTreeMap::new();
    for (index, entry) in entries.iter().enumerate() {
        if let Some(run) = entry.run.as_deref() {
            after.insert(run, index);
        }
    }
    let mut ordered = Vec::with_capacity(entries.len());
    let mut held: std::collections::BTreeMap<&str, &Entry> = std::collections::BTreeMap::new();
    for (index, entry) in entries.iter().enumerate() {
        match entry.run.as_deref() {
            Some(run) if entry.last && after[run] != index => {
                held.insert(run, entry);
            }
            _ => ordered.push(entry),
        }
        if let Some(run) = entry.run.as_deref()
            && after[run] == index
            && let Some(terminal) = held.remove(run)
        {
            ordered.push(terminal);
        }
    }
    ordered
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

/// A RustFlow run's `run` object: its id and, for a run an automation
/// started, the `rflow_trigger` facet and, for a tick, `nominalTime`.
fn trigger_run(id: &str, started: Option<&StartedBy>) -> Value {
    let Some(started) = started else {
        return json!({"runId":id});
    };
    let mut trigger = json!({"level":"observed","automation":started.automation,
        "kind":started.kind});
    if let Some(key) = &started.key {
        trigger["key"] = json!(key);
    }
    if let Some(upstream) = &started.upstream_run {
        trigger["upstreamRun"] = json!(upstream);
    }
    if let Some(schedule) = &started.schedule {
        trigger["schedule"] = json!(schedule);
    }
    if started.evaluation {
        trigger["evaluation"] = json!(true);
    }
    let mut facets = json!({"rflow_trigger":standard(RFLOW_TRIGGER, trigger)});
    if let Some((start, end)) = started.nominal() {
        let mut nominal = json!({"nominalStartTime":start});
        if let Some(end) = end {
            nominal["nominalEndTime"] = json!(end);
        }
        facets["nominalTime"] = standard(NOMINAL_TIME, nominal);
    }
    json!({"runId":id,"facets":facets})
}

/// The `rflow_gate` facet of an attempt of a gated or ordered invocation:
/// the stream units it occupies and guard 9's retained admission of its
/// dispatch (`epoch`), with the gate tree and the cut it read. `None` for
/// an invocation with neither.
fn gate_facet(
    units: &[Value],
    decisions: &[flow_store_api::orders::OrderDecisionRow],
    epoch: i64,
) -> Result<Option<Value>, flow_model::Error> {
    let admitted = decisions.iter().find(|d| {
        d.epoch == epoch && d.kind == flow_store_api::orders::OrderDecisionKind::Admitted
    });
    if units.is_empty() && admitted.is_none() {
        return Ok(None);
    }
    let mut body = json!({"level":"observed"});
    if !units.is_empty() {
        body["units"] = json!(units);
    }
    if let Some(d) = admitted {
        let gates: Value = serde_json::from_str(&d.gates).map_err(|_| UNAVAILABLE)?;
        body["decision"] = json!({"kind":d.kind.as_str(),"gates":gates,
            "cutTime":time(d.cut_ms)?});
    }
    Ok(Some(standard(RFLOW_GATE, body)))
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

/// `dataset` with what the worker observed of its value: the standard
/// `schema` facet and `outputStatistics.rowCount` of an Arrow value, and
/// `rflow_schema`. `size` is the stored value's size.
fn with_schema(
    mut dataset: Value,
    schema: Option<&flow_store::native_task::CatalogWorkspaceSchema>,
    size: u64,
) -> Value {
    let Some(schema) = schema else {
        return dataset;
    };
    fn standard_fields(fields: &Value) -> Vec<Value> {
        fields
            .as_array()
            .into_iter()
            .flatten()
            .map(|f| {
                let mut out = json!({"name":f["name"],"type":f["type"]});
                if let Some(children) = f.get("fields") {
                    out["fields"] = json!(standard_fields(children));
                }
                out
            })
            .collect()
    }
    fn nullability(fields: &Value) -> Vec<Value> {
        fields
            .as_array()
            .into_iter()
            .flatten()
            .map(|f| {
                let mut out = json!({"name":f["name"],"nullable":f["nullable"]});
                if let Some(children) = f.get("fields") {
                    out["fields"] = json!(nullability(children));
                }
                out
            })
            .collect()
    }
    let mut observed = json!({"level":"observed","format":schema.format,"digest":schema.digest});
    if !dataset["facets"].is_object() {
        dataset["facets"] = json!({});
    }
    if schema.format == "npy/1" {
        observed["dtype"] = json!(schema.dtype);
        observed["shape"] = json!(schema.shape);
    } else {
        observed["fields"] = json!(nullability(&schema.fields));
        dataset["facets"]["schema"] = standard(
            SCHEMA_FACET,
            json!({"fields":standard_fields(&schema.fields)}),
        );
        if let Some(rows) = schema.rows {
            let statistics = &mut dataset["outputFacets"]["outputStatistics"];
            if statistics.is_object() {
                statistics["rowCount"] = json!(rows);
            } else {
                *statistics = standard(OUTPUT_STATISTICS, json!({"rowCount":rows,"size":size}));
            }
        }
    }
    dataset["facets"]["rflow_schema"] = standard(RFLOW_SCHEMA, observed);
    dataset
}

/// The dataset of one accepted asset materialization.
fn asset_dataset(
    snapshot: &Snapshot,
    namespace: &str,
    m: &flow_store_api::MaterializationRow,
) -> Value {
    use flow_store_api::CheckVerdict;
    let checks: Vec<&flow_store_api::CheckResultRow> = snapshot
        .check_results
        .iter()
        .filter(|c| c.commit == m.commit && c.asset == m.asset && c.partition == m.partition)
        .collect();
    let mut body = json!({"level":"accepted","asset":m.asset,
        "materialization":flow_engine::assets::materialization_id(
            &snapshot.deployment.namespace, &m.commit, &m.asset, m.partition.as_deref()),
        "commit":m.commit,"slot":m.slot,
        "checks":checks.iter().map(|c| json!({"name":c.check,
            "severity":c.severity.as_str(),"verdict":c.verdict.as_str()})).collect::<Vec<_>>()});
    if let Some(partition) = &m.partition {
        body["partition"] = json!(partition);
    }
    let mut facets = json!({
        "version":standard(VERSION, json!({"datasetVersion":snapshot.versions.id(&m.digest)})),
        "rflow_materialization":standard(RFLOW_MATERIALIZATION, body)});
    let assertions: Vec<Value> = checks
        .iter()
        .filter(|c| c.verdict.evaluated())
        .map(|c| {
            json!({"assertion":c.check,"success":c.verdict == CheckVerdict::Pass,
                "severity":c.severity.as_str()})
        })
        .collect();
    if !assertions.is_empty() {
        facets["dataQualityAssertions"] = standard(ASSERTIONS, json!({"assertions":assertions}));
    }
    json!({"namespace":namespace,"name":m.asset,"facets":facets,
        "outputFacets":{"outputStatistics":standard(OUTPUT_STATISTICS, json!({"size":m.size}))}})
}

/// The run events of one native run (or of every run in the snapshot when
/// `run` is `None`), ordered by event time and then by a stable key, and
/// the declared events of the plan revisions those runs used.
pub(crate) fn events(
    snapshot: &Snapshot,
    run: Option<&str>,
    options: Options,
) -> Result<Export, Failure> {
    // What the flows' overrides leave out of lineage, then the rest.
    let flows = FlowExports::of_documents(&snapshot.flows).map_err(|_| UNAVAILABLE)?;
    let view = flows.view(snapshot, GeneratedExport::Lineage);
    let snapshot = &view;
    let facts = plan_facts::facts(snapshot)?;
    let ns = Namespace::of(snapshot);
    let namespace = ns.jobs();
    let datasets = ns.values();
    let assets = ns.assets();
    let plans = plan_facts::plans(snapshot)?;
    let mut out: Vec<Pending> = Vec::new();
    for (r, started) in snapshot
        .runs
        .iter()
        .filter(|r| run.is_none_or(|run| r.run == run))
        .map(|r| (r, StartedBy::of(r.context.as_deref())))
        .filter(|(_, started)| {
            options.include_evaluations || !started.as_ref().is_some_and(|s| s.evaluation)
        })
        .filter(|(r, _)| flows.of(r.flow.as_deref()).emits("run"))
    {
        let dag = dag(&facts, r);
        let parent_id = run_id(&[&ns.id, &r.run]);
        let mut parent_run = trigger_run(&parent_id, started.as_ref());
        if let Some(facet) = slices::partitions_facet(snapshot, &r.run) {
            parent_run["facets"]["rflow_partitions"] = facet;
        }
        let parent_job = json!({"namespace":namespace,"name":dag.0});
        let invocations: Vec<_> = snapshot
            .invocations
            .iter()
            .filter(|i| i.id.run == r.run)
            .collect();
        // The physical datasets the run's plan revision declares.
        let physical = plans
            .get(r.revision.as_str())
            .map(physical::of)
            .unwrap_or_default();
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
            physical::rename(&mut e, &assets, &physical);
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
                parent_run.clone(),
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
                event(kind, ended, parent_run.clone(), dag_job.clone(), none())?,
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
                    .map(|v| v.version.as_str());
                inputs.push(value_dataset(&datasets, name, digest));
            }
            // Then the asset input slices its admission pinned.
            inputs.extend(slices::pinned_inputs(snapshot, &ns.assets(), &r.run, task));
            // And the versions its consumer ports were given.
            consumed::add_consumed(snapshot, &ns.assets(), &r.run, task, &mut inputs);
            let inputs = if inputs.is_empty() {
                Value::Null
            } else {
                json!(inputs)
            };
            let units: Vec<Value> = snapshot
                .members_of(&r.run, task)
                .iter()
                .map(|m| {
                    let mut unit = json!({"stream":m.stream,"position":m.position});
                    if let Some(u) = snapshot.unit(&m.stream, &m.position) {
                        unit["label"] = json!(u.label);
                    }
                    unit
                })
                .collect();
            let decisions = snapshot.decisions_of(&r.run, task);
            let attempts = snapshot.attempts_of(&r.run, task);
            // The first attempt of the OpenLineage run in progress and the
            // checkpoints it has ended with so far: an attempt that ended
            // as a checkpoint and the attempts that continue it, to the
            // first that ends otherwise, are one run.
            let mut resuming: Option<(&AttemptRow, usize)> = None;
            for (index, a) in attempts.iter().enumerate() {
                let (first, checkpoints) = resuming.take().unwrap_or((a, 0));
                let id = run_id(&[&ns.id, &first.id]);
                let facets = |a: &AttemptRow,
                              extra: Option<(&str, Value)>,
                              outputs: Option<&str>|
                 -> Result<Value, flow_model::Error> {
                    let mut attempt = json!({"level":"observed","attempt":a.id,
                        "epoch":a.epoch,"state":a.state.as_str()});
                    if !inputs.is_null() {
                        attempt["inputs"] = json!({"level":"supplied"});
                    }
                    if let Some(commit) = outputs {
                        attempt["outputs"] = json!({"level":"accepted","commit":commit});
                    }
                    if checkpoints > 0 && a.id != first.id {
                        attempt["resumed"] = json!({"attempt":first.id,"epoch":first.epoch,
                            "checkpoints":checkpoints});
                    }
                    let mut f = json!({
                        "parent":standard(PARENT, json!({"run":{"runId":parent_id},
                            "job":parent_job,
                            "root":{"run":{"runId":parent_id},"job":parent_job}})),
                        "rflow_attempt":standard(RFLOW_ATTEMPT, attempt)});
                    if let Some(gate) = gate_facet(&units, decisions, a.epoch)? {
                        f["rflow_gate"] = gate;
                    }
                    if let Some((key, value)) = extra {
                        f[key] = value;
                    }
                    Ok(f)
                };
                if checkpoints == 0 {
                    let key = format!("{}\0{task}\0{:020}", r.run, a.epoch);
                    out.push((
                        a.started_at_ms,
                        format!("{key}\0start"),
                        event(
                            "START",
                            a.started_at_ms,
                            json!({"runId":id,"facets":facets(a, None, None)?}),
                            job.clone(),
                            (inputs.clone(), Value::Null),
                        )?,
                        Skip::Run([json!(r.run), json!(task), json!(a.id)]),
                    ));
                }
                let Some(ended) = a.ended_at_ms else {
                    continue;
                };
                let key = format!("{}\0{task}\0{:020}", r.run, a.epoch);
                let this = accepted.filter(|c| c.attempt == a.id);
                let (kind, extra, outputs, commit) = match (a.state, this) {
                    // A checkpoint ends no run: the next attempt continues
                    // it. Only an invocation that ended while it waited
                    // (a cancelled run) aborts it, at the checkpoint.
                    (AttemptState::Deferred, _) => {
                        if index + 1 < attempts.len() || !i.state.is_terminal() {
                            resuming = Some((first, checkpoints + 1));
                            continue;
                        }
                        ("ABORT", None, Value::Null, None)
                    }
                    (AttemptState::Succeeded, Some(c)) => {
                        // A slice of a partitioned asset is one record of
                        // that asset's output dataset, after the others.
                        let mut slots: Vec<Value> = facts
                            .values_of(&c.commit)
                            .iter()
                            .filter_map(|v| {
                                let dataset = match snapshot
                                    .materializations
                                    .iter()
                                    .find(|m| m.commit == c.commit && m.slot == v.slot)
                                {
                                    Some(m) if m.partition.is_some() => return None,
                                    Some(m) => asset_dataset(snapshot, &ns.assets(), m),
                                    None => value_dataset(
                                        &datasets,
                                        format!("{}/{task}/{}", dag.0, v.slot),
                                        Some(&v.version),
                                    ),
                                };
                                Some(with_schema(dataset, v.schema.as_ref(), v.bytes))
                            })
                            .collect();
                        slots.extend(slices::accepted_outputs(snapshot, &ns.assets(), &c.commit));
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
                    (state, _) => {
                        return Err(Failure::Unexportable {
                            run: r.run.clone(),
                            task: task.to_owned(),
                            attempt: a.id.clone(),
                            state: state.as_str(),
                        });
                    }
                };
                out.push((
                    ended,
                    format!("{key}\0end"),
                    event(
                        kind,
                        ended,
                        json!({"runId":id,"facets":facets(a, extra, commit)?}),
                        job.clone(),
                        (inputs.clone(), outputs),
                    )?,
                    Skip::Run([json!(r.run), json!(task), json!(a.id)]),
                ));
            }
        }
    }
    out.sort_by(|a, b| (a.0, &a.1).cmp(&(b.0, &b.1)));
    let mut statics = declared::events(snapshot, &facts, &ns, run, &flows, options.source)?;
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
    let mut entry = Entry {
        identity: identity(&event),
        family: family(&event),
        run: None,
        last: false,
        at: Place::Skipped(export.skipped.len()),
    };
    if let Skip::Run([run, task, _]) = &at {
        entry.run = run.as_str().map(str::to_owned);
        // A RustFlow run's own event that is not its start.
        entry.last = run.is_string() && task.is_null() && event["eventType"] != "START";
    }
    match (parse_standard(&bytes, &mut budget), at) {
        (Ok(_), Skip::Run(_)) => {
            entry.at = Place::Event(export.events.len());
            export.events.push(event);
            export.entries.push(entry);
        }
        (Ok(_), Skip::Static(..)) => {
            entry.at = Place::Declared(export.declared.len());
            export.declared.push(event);
            export.entries.push(entry);
        }
        (Err(flow_model::Error("RESOURCE_LIMIT")), Skip::Run([run, task, attempt])) => {
            export.entries.push(entry);
            export.skipped.push(json!({
                "run":run,"task":task,"attempt":attempt,"eventType":event["eventType"],
                "eventTime":event["eventTime"],"bytes":bytes.len(),
                "reason":"EVENT_TOO_LARGE"}));
        }
        (Err(flow_model::Error("RESOURCE_LIMIT")), Skip::Static(family, name)) => {
            export.entries.push(entry);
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

    fn entry(run: Option<&str>, last: bool, at: usize) -> Entry {
        Entry {
            identity: format!("e{at}"),
            family: if run.is_some() { "run" } else { "job" },
            run: run.map(str::to_owned),
            last,
            at: Place::Event(at),
        }
    }

    #[test]
    fn a_terminal_event_follows_every_event_of_its_run() {
        let entries = [
            entry(Some("a"), false, 0),
            entry(Some("a"), true, 1),
            entry(Some("b"), false, 2),
            entry(None, false, 3),
            entry(Some("a"), false, 4),
            entry(Some("b"), true, 5),
        ];
        let order: Vec<_> = terminal_last(&entries)
            .iter()
            .map(|e| e.identity.as_str())
            .collect();
        assert_eq!(order, ["e0", "e2", "e3", "e4", "e1", "e5"]);
    }

    #[test]
    fn identities_follow_the_dedupe_key_and_families_the_event_shape() {
        let run = json!({"eventType":"COMPLETE","eventTime":"2026-11-29T00:00:00.000Z",
            "run":{"runId":"r1"},"job":{"namespace":"n","name":"j"}});
        assert_eq!(family(&run), "run");
        let mut facets = run.clone();
        facets["run"]["facets"] = json!({"x":1});
        facets["job"]["name"] = json!("other");
        assert_eq!(
            identity(&facets),
            identity(&run),
            "(runId, eventType, eventTime)"
        );
        let mut start = run.clone();
        start["eventType"] = json!("START");
        assert_ne!(identity(&start), identity(&run));
        let job = json!({"eventTime":"2026-11-29T00:00:00.000Z",
            "job":{"namespace":"n","name":"r1"}});
        let dataset = json!({"eventTime":"2026-11-29T00:00:00.000Z",
            "dataset":{"namespace":"n","name":"r1"}});
        assert_eq!((family(&job), family(&dataset)), ("job", "dataset"));
        assert_ne!(identity(&job), identity(&dataset));
        // A declared event: once per name and plan revision, whatever its
        // eventTime (the first run of the revision may be removed).
        let declared = |time: &str, revision: &str| {
            json!({"eventTime":time,"job":{"namespace":"n","name":"etl",
                "facets":{"rflow_structure":{"planRevision":revision}}}})
        };
        let first = declared("2026-11-29T00:00:00.000Z", "rev-1");
        assert_eq!(
            identity(&first),
            identity(&declared("2026-12-01T00:00:00.000Z", "rev-1"))
        );
        assert_ne!(
            identity(&first),
            identity(&declared("2026-11-29T00:00:00.000Z", "rev-2"))
        );
        let asset = |revision: &str| {
            json!({"eventTime":"2026-11-29T00:00:00.000Z","dataset":{"namespace":"n",
                "name":"sales","facets":{"rflow_asset":{"planRevision":revision}}}})
        };
        assert_ne!(identity(&asset("rev-1")), identity(&asset("rev-2")));
        assert!(identity(&run).starts_with("sha256:") && identity(&run).len() == 71);
    }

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
            source: None,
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
