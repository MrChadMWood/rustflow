//! Project desired state: plan, apply and registered flows (`rflow project
//! plan|apply|status`, `rflow deploy submit --flow`).
//!
//! A project's desired state is a set of flows and resources, each a list of
//! effective [`Value`]s with their origin and source. [`Engine::plan_project`]
//! compares it with what the deployment last applied and returns a
//! deterministic `rflow.project-plan/1` document (`docs/reference/project-plan.md`):
//! every flow and resource with its action, every effective value, the
//! backend base it was computed against and a digest over all of it.
//! [`Engine::apply_project`] writes such a document in one transaction under
//! the deployment lock, or refuses it as edited (`PROJECT_PLAN_DIGEST`) or
//! computed against another state (`PROJECT_PLAN_STALE`). Applying an applied
//! plan again replays and writes nothing.
//!
//! ```text
//! desired ──plan_project──► plan document ──apply_project──► project_revision
//!            (read)          base + digest     (lock 1)        flow / resource
//!                                                              route_policy
//! ```
//!
//! A flow's name is its stable identity: runs submitted by name record it
//! (`run.flow`), and later lineage and catalog jobs name the same flow. The
//! `flow` row names the plan revision new runs use; a run keeps the revision
//! it was admitted with.
//!
//! Ownership, pruning and drift: a flow this project applied and no
//! longer declares is warned about (`FLOW_MISSING`), ignored, or, with
//! [`OnMissing::Retire`], retired: its row keeps its revision and values,
//! new runs are refused with [`FLOW_RETIRED`], and the plan counts its
//! unfinished runs, open holds and once admissions. A protected flow fails
//! such a plan ([`FLOW_PROTECTED`]). A flow or resource no project applied
//! (`direct`, or a routing policy published by hand) is `adopt`ed; one
//! another project applied is refused ([`RESOURCE_OWNED_ELSEWHERE`]) unless
//! the plan takes ownership. A routing policy published over the project's
//! own (`rflow policy publish --override-project`) is `drifted`, and apply
//! restores the project's.

use crate::eligibility::PolicySpec;
use crate::plan::{Diagnostic, PlanSpec, RunRequest};
use crate::*;
use flow_model::identity::blob_digest;
use serde_json::{Map, Value as Json, json};
use std::collections::BTreeMap;

mod automation;
mod partitions;
pub use automation::{
    AUTOMATION_CONFLICT, AUTOMATION_CRON, AUTOMATION_PROTECTED, AUTOMATION_START,
    AUTOMATION_TARGET_MISSING, AUTOMATION_TIMEZONE, CalendarSource, DesiredAutomation, checked,
    pin_calendar, preview, start_ms,
};
pub use partitions::{
    ACTION_KIND as PARTITION_DOMAIN_ACTION, DesiredDomain, DesiredPartitions,
    PARTITION_DOMAIN_CONFLICT, PARTITION_DOMAIN_INVALID, PARTITION_DOMAIN_TIMEZONE,
};

/// The plan document schema.
pub const PLAN_SCHEMA: &str = "rflow.project-plan/1";
/// The name of a singleton resource (`route_policy`, `generation`,
/// `maintenance`).
pub const SINGLETON: &str = "default";
/// The `retention_policy` resource whose `idle` value `workers.reap` reads.
pub const WORKER_RETENTION: &str = "workers";

/// A new run of a retired flow.
pub const FLOW_RETIRED: &str = "FLOW_RETIRED";
/// A plan that would retire a flow whose applied `protect` is true.
pub const FLOW_PROTECTED: &str = "FLOW_PROTECTED";
/// A flow or resource another project applied.
pub const RESOURCE_OWNED_ELSEWHERE: &str = "RESOURCE_OWNED_ELSEWHERE";
/// An imperative change of a resource a project manages, without
/// `--override-project`.
pub const RESOURCE_MANAGED_BY_PROJECT: &str = "RESOURCE_MANAGED_BY_PROJECT";

/// What a plan does with a flow this project applied and no longer
/// declares (`flows.on-missing`; `--prune` is `Retire`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum OnMissing {
    /// Nothing, and no warning.
    Ignore,
    /// Nothing; the plan warns `FLOW_MISSING`.
    #[default]
    Warn,
    /// The plan retires the flow.
    Retire,
}

impl OnMissing {
    pub fn parse(text: &str) -> Option<Self> {
        match text {
            "ignore" => Some(Self::Ignore),
            "warn" => Some(Self::Warn),
            "retire" => Some(Self::Retire),
            _ => None,
        }
    }
}

/// One effective value of a flow or resource.
#[derive(Debug, Clone, PartialEq)]
pub struct Value {
    /// Dotted path within the flow or resource.
    pub path: String,
    pub value: Json,
    /// `explicit`, `default` or `derived`.
    pub origin: String,
    /// `FILE:LINE`, `builtin` or a command-line flag.
    pub source: String,
}

/// A flow of the desired state with its lowered plan.
#[derive(Debug, Clone, PartialEq)]
pub struct DesiredFlow {
    pub name: String,
    pub plan: PlanSpec,
    /// Effective values; the plan engine adds `revision`.
    pub values: Vec<Value>,
}

/// A resource of the desired state.
#[derive(Debug, Clone, PartialEq)]
pub struct DesiredResource {
    pub kind: ResourceKind,
    pub name: String,
    pub values: Vec<Value>,
}

/// What a project declares for one target.
#[derive(Debug, Clone, PartialEq)]
pub struct Desired {
    pub project: String,
    pub target: String,
    /// The namespace the target expects; a different backend namespace is a
    /// warning.
    pub namespace: String,
    pub flows: Vec<DesiredFlow>,
    /// The routing policy and its values; the plan engine adds `revision`.
    pub policy: PolicySpec,
    pub policy_values: Vec<Value>,
    /// Every other resource. `route_policy` is refused here.
    pub resources: Vec<DesiredResource>,
    /// Schedules, by name.
    pub automations: Vec<DesiredAutomation>,
    /// Warnings of the project loader, carried into the plan.
    pub warnings: Vec<Json>,
    /// What to do with an applied flow the project no longer declares.
    pub on_missing: OnMissing,
    /// What to do with an applied automation the project no longer declares
    /// (`schedules.on-missing`, `retire` by default).
    pub automation_on_missing: OnMissing,
    /// Adopt flows and resources another project applied instead of
    /// refusing them (`--take-ownership`).
    pub take_ownership: bool,
    /// Partition domains: the `partitions:` section and the time
    /// domains derived from code.
    pub partitions: DesiredPartitions,
}

/// A computed plan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProjectPlan {
    /// The canonical plan document.
    pub document: Vec<u8>,
    pub plan_digest: String,
    /// Actions other than `none`.
    pub changes: usize,
}

/// The result of an apply.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Applied {
    pub generation: i64,
    pub plan_digest: String,
    /// The plan was already applied; nothing was written.
    pub replayed: bool,
    /// Actions other than `none` this apply wrote.
    pub changes: usize,
    pub policy_generation: i64,
}

/// The deployment's applied project state, for `rflow project status`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProjectStatus {
    pub deployment: DeploymentRow,
    pub state: ProjectState,
    pub policy_generation: i64,
    pub state_digest: String,
}

pub(crate) fn refusal(code: &'static str, message: impl Into<String>) -> Error {
    Error::Invalid(vec![Diagnostic {
        code,
        task: None,
        message: message.into(),
    }])
}

/// Canonical JSON: object keys sorted, no insignificant whitespace.
pub fn canonical(value: &Json) -> String {
    let mut out = String::new();
    write_canonical(value, &mut out);
    out
}

fn write_canonical(value: &Json, out: &mut String) {
    match value {
        Json::Object(map) => {
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort();
            out.push('{');
            for (index, key) in keys.into_iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                out.push_str(&Json::String(key.clone()).to_string());
                out.push(':');
                write_canonical(&map[key], out);
            }
            out.push('}');
        }
        Json::Array(items) => {
            out.push('[');
            for (index, item) in items.iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                write_canonical(item, out);
            }
            out.push(']');
        }
        other => out.push_str(&other.to_string()),
    }
}

const BASE64: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

/// Standard padded base64.
pub fn base64(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let word = (u32::from(chunk[0]) << 16)
            | (u32::from(*chunk.get(1).unwrap_or(&0)) << 8)
            | u32::from(*chunk.get(2).unwrap_or(&0));
        for index in 0..4 {
            if index <= chunk.len() {
                out.push(BASE64[(word >> (18 - 6 * index) & 63) as usize] as char);
            } else {
                out.push('=');
            }
        }
    }
    out
}

/// The bytes of standard padded base64, or `None`.
pub fn unbase64(text: &str) -> Option<Vec<u8>> {
    let bytes = text.as_bytes();
    if !bytes.len().is_multiple_of(4) {
        return None;
    }
    let mut out = Vec::with_capacity(bytes.len() / 4 * 3);
    for (number, chunk) in bytes.chunks(4).enumerate() {
        let last = number + 1 == bytes.len() / 4;
        let pad = chunk.iter().rev().take_while(|byte| **byte == b'=').count();
        if pad > 2 || (pad > 0 && !last) {
            return None;
        }
        let mut word = 0u32;
        for byte in &chunk[..4 - pad] {
            let digit = BASE64.iter().position(|known| known == byte)? as u32;
            word = word << 6 | digit;
        }
        word <<= 6 * pad as u32;
        let decoded = [(word >> 16) as u8, (word >> 8) as u8, word as u8];
        out.extend_from_slice(&decoded[..3 - pad]);
    }
    (base64(&out) == text).then_some(out)
}

fn value_json(value: &Value) -> Json {
    json!({
        "path": value.path,
        "value": value.value,
        "origin": value.origin,
        "source": value.source,
    })
}

fn parse_value(item: &Json) -> Option<Value> {
    let object = item.as_object()?;
    let text = |key: &str| object.get(key)?.as_str().map(str::to_owned);
    // A changed value carries `before` and `after`; `after` is its value.
    let value = object.get("value").or_else(|| object.get("after"))?.clone();
    Some(Value {
        path: text("path")?,
        value,
        origin: text("origin")?,
        source: text("source")?,
    })
}

/// The stored document of a flow or resource: its values, by path.
fn values_document(values: &[Value]) -> String {
    canonical(&Json::Array(values.iter().map(value_json).collect()))
}

pub(crate) fn stored_values(document: &str) -> Option<Vec<Value>> {
    let parsed: Json = serde_json::from_str(document).ok()?;
    parsed.as_array()?.iter().map(parse_value).collect()
}

/// The digest of a flow's or resource's effective values. Origins and
/// sources are provenance, not state: moving a line changes neither.
pub fn values_digest(values: &[Value]) -> String {
    let pairs: Vec<Json> = values
        .iter()
        .map(|value| json!([value.path, value.value]))
        .collect();
    blob_digest(
        format!(
            "rflow/project-values/v1\0{}",
            canonical(&Json::Array(pairs))
        )
        .as_bytes(),
    )
}

fn sorted(mut values: Vec<Value>, what: &str) -> Result<Vec<Value>> {
    values.sort_by(|a, b| a.path.cmp(&b.path));
    if values.windows(2).any(|pair| pair[0].path == pair[1].path)
        || values
            .iter()
            .any(|value| value.path.is_empty() || value.path.len() > 512)
        || values
            .iter()
            .any(|value| !matches!(value.origin.as_str(), "explicit" | "default" | "derived"))
    {
        return Err(refusal(
            "PROJECT_INVALID",
            format!("{what} has an empty, repeated or unknown value path or origin"),
        ));
    }
    Ok(values)
}

fn with_value(mut values: Vec<Value>, path: &str, value: Json, source: String) -> Vec<Value> {
    values.retain(|existing| existing.path != path);
    values.push(Value {
        path: path.to_owned(),
        value,
        origin: "derived".to_owned(),
        source,
    });
    values
}

fn revision_of(values: &[Value]) -> Option<&str> {
    values
        .iter()
        .find(|value| value.path == "revision")
        .and_then(|value| value.value.as_str())
}

/// One planned flow or resource with its stored counterpart.
struct Planned {
    kind: &'static str,
    name: String,
    values: Vec<Value>,
    digest: String,
    /// Stored `(digest, values, changed_generation)`; `None` creates.
    stored: Option<(String, Vec<Value>, i64)>,
    /// `adopt`, `drifted`, `reactivate` or `retire`, whatever the digests.
    forced: Option<&'static str>,
    /// Members of the action beyond the common ones (the previous owner of
    /// an adopted row, the counts of a retired flow).
    extra: Map<String, Json>,
}

impl Planned {
    fn new(
        kind: &'static str,
        name: String,
        values: Vec<Value>,
        stored: Option<(String, Vec<Value>, i64)>,
    ) -> Self {
        Self {
            kind,
            name,
            digest: values_digest(&values),
            values,
            stored,
            forced: None,
            extra: Map::new(),
        }
    }

    fn action(&self) -> &'static str {
        match (&self.stored, self.forced) {
            (_, Some(forced)) => forced,
            (None, None) => "create",
            (Some((digest, _, _)), None) if *digest == self.digest => "none",
            (Some(_), None) => "update",
        }
    }

    fn json(&self) -> Json {
        let action = self.action();
        let compared = self.stored.is_some() && !matches!(action, "none" | "retire");
        let before: BTreeMap<&str, &Json> = match &self.stored {
            Some((_, values, _)) if compared => values
                .iter()
                .map(|value| (value.path.as_str(), &value.value))
                .collect(),
            _ => BTreeMap::new(),
        };
        let mut values: Vec<Json> = self
            .values
            .iter()
            .map(|value| {
                let mut entry = value_json(value);
                if compared {
                    let old = before.get(value.path.as_str()).copied();
                    if old != Some(&value.value) {
                        let object = entry.as_object_mut().expect("object");
                        object.remove("value");
                        object.insert("before".into(), old.cloned().unwrap_or(Json::Null));
                        object.insert("after".into(), value.value.clone());
                    }
                }
                entry
            })
            .collect();
        // Values the stored state has and the desired state no longer sets.
        for (path, old) in &before {
            if !self.values.iter().any(|value| value.path == *path) {
                values.push(json!({
                    "path": path, "before": old, "after": null,
                    "origin": "removed", "source": "stored",
                }));
            }
        }
        values.sort_by(|a, b| a["path"].as_str().cmp(&b["path"].as_str()));
        let mut entry = json!({
            "kind": self.kind,
            "name": self.name,
            "action": action,
            "after": self.digest,
            "values": values,
        });
        if let Some((digest, _, _)) = &self.stored {
            entry["before"] = json!(digest);
        }
        for (key, value) in &self.extra {
            entry[key] = value.clone();
        }
        entry
    }
}

/// What a plan does with a stored row of another owner: adopt a `direct`
/// one, or with `take_ownership` one of another project; otherwise refuse.
fn ownership(
    planned: &mut Planned,
    managed_by: &str,
    owner: &str,
    desired: &Desired,
) -> Result<()> {
    if managed_by == owner {
        return Ok(());
    }
    if managed_by != MANAGED_DIRECT && !desired.take_ownership {
        return Err(owned_elsewhere(
            planned.kind,
            &planned.name,
            managed_by,
            &desired.project,
        ));
    }
    planned.forced = Some("adopt");
    planned.extra.insert("managed_by".into(), json!(managed_by));
    Ok(())
}

fn state_digest(
    state: &ProjectState,
    policy: Option<&PolicyHead>,
    automations: &[AutomationRow],
    domains: &[flow_store_api::partitions::PartitionDomainRow],
    bindings: &[flow_store_api::partitions::AssetPartitionRow],
) -> String {
    let flows: Vec<Json> = state
        .flows
        .iter()
        .map(|flow| {
            json!([
                flow.name,
                flow.revision,
                flow.state.as_str(),
                flow.digest,
                flow.managed_by
            ])
        })
        .collect();
    let resources: Vec<Json> = state
        .resources
        .iter()
        .map(|row| json!([row.kind.as_str(), row.name, row.digest, row.managed_by]))
        .collect();
    let mut document = json!({
        "flows": flows,
        "resources": resources,
        "automations": automation::digest_entries(automations),
        "partition_domains": partitions::digest_entries(domains),
        "policy": policy.map(|head| head.policy.revision.clone()),
        "project": state.head.as_ref().map(|head| head.generation),
    });
    // Only when there is one: a deployment without bindings keeps its digest.
    if !bindings.is_empty() {
        document["asset_partitions"] = json!(partitions::binding_entries(bindings));
    }
    blob_digest(format!("rflow/project-state/v1\0{}", canonical(&document)).as_bytes())
}

/// The base a plan is computed against.
fn base(
    deployment: &DeploymentRow,
    state: &ProjectState,
    policy: Option<&PolicyHead>,
    automations: &[AutomationRow],
    domains: &[flow_store_api::partitions::PartitionDomainRow],
    bindings: &[flow_store_api::partitions::AssetPartitionRow],
) -> (Json, Json) {
    (
        json!(deployment.incarnation),
        json!({
            "project_generation": state.head.as_ref().map_or(0, |head| head.generation),
            "policy_generation": policy.map_or(0, |head| head.policy.generation),
            "state_digest": state_digest(state, policy, automations, domains, bindings),
        }),
    )
}

/// Whether a plan base is that of a deployment where no project was applied
/// and no routing policy was published.
fn new_base(base: &Json) -> bool {
    base["project_generation"] == json!(0) && base["policy_generation"] == json!(0)
}

fn managed(project: &str) -> String {
    format!("project:{project}")
}

fn owned_elsewhere(kind: &str, name: &str, owner: &str, project: &str) -> Error {
    refusal(
        RESOURCE_OWNED_ELSEWHERE,
        format!(
            "{kind} {name} is managed by {owner}, not project {project}; \
             plan with --take-ownership to adopt it"
        ),
    )
}

/// The `plan_digest` of a plan document: over its canonical JSON without the
/// `plan_digest` member.
/// The stream of each ordered task of a flow's plan, with the start a new
/// stream takes: the declared one, else the derived `tasks.T.order.start`
/// of the flow's values (the earliest start of its schedules); `None`
/// when neither is set (the creating apply's time).
fn order_streams(plan: &PlanSpec, flow: &str, values: &[Value]) -> Vec<(String, Option<String>)> {
    plan.order
        .iter()
        .filter_map(|(task, declared)| {
            let spec = crate::order::OrderSpec::parse(declared).ok()?;
            let stream = spec.stream_of(Some(flow), task)?;
            let derived = || {
                let path = format!("tasks.{task}.order.start");
                values
                    .iter()
                    .find(|value| value.path == path)
                    .and_then(|value| value.value.as_str())
                    .filter(|start| flow_core::tick::parse_key(start).is_some())
                    .map(str::to_owned)
            };
            Some((stream, spec.start.clone().or_else(derived)))
        })
        .collect()
}

pub fn plan_digest(document: &Map<String, Json>) -> String {
    let mut body = document.clone();
    body.remove("plan_digest");
    blob_digest(format!("rflow/project-plan/v1\0{}", canonical(&Json::Object(body))).as_bytes())
}

/// Parse an applied duration value: `forever` is `None`; otherwise
/// milliseconds.
pub fn duration_ms(text: &str) -> Option<Option<i64>> {
    if text == "forever" {
        return Some(None);
    }
    let unit = match text.chars().last()? {
        's' => 1_000,
        'm' => 60_000,
        'h' => 3_600_000,
        'd' => 86_400_000,
        'w' => 7 * 86_400_000,
        'y' => 365 * 86_400_000,
        _ => return None,
    };
    let count: i64 = text[..text.len() - 1].parse().ok().filter(|n| *n > 0)?;
    Some(Some(count.checked_mul(unit)?))
}

impl<S: Store> Engine<S> {
    /// The consumers and sources a flow's plan declares and retires
    ///, as members of its action, with their warnings.
    fn capture_extra(
        tx: &mut S::Tx<'_>,
        entry: &mut Planned,
        warnings: &mut Vec<Json>,
        plan: Option<&PlanSpec>,
        stored: &(
            Vec<flow_store_api::consumers::ConsumerRow>,
            Vec<flow_store_api::sources::SourceRow>,
        ),
    ) -> Result<()> {
        let changes = crate::consumers::capture_changes(tx, &entry.name, plan, stored)?;
        if !changes.consumers.is_empty() {
            entry
                .extra
                .insert("consumers".into(), Json::Array(changes.consumers));
        }
        if !changes.sources.is_empty() {
            entry
                .extra
                .insert("sources".into(), Json::Array(changes.sources));
        }
        warnings.extend(changes.warnings);
        Ok(())
    }

    /// The deployment's applied project state from one read.
    pub fn project_status(&mut self) -> Result<ProjectStatus> {
        let mut tx = self.store.begin(Intent::Read)?;
        let (deployment, _) = tx.load_deployment()?;
        let state = tx.load_project()?;
        let policy = tx.load_policy()?;
        let automations = automation::load_all(&mut tx)?;
        let domains = partitions::load_all(&mut tx)?;
        let bindings = partitions::load_bindings(&mut tx)?;
        Ok(ProjectStatus {
            state_digest: state_digest(&state, policy.as_ref(), &automations, &domains, &bindings),
            policy_generation: policy.map_or(0, |head| head.policy.generation),
            deployment,
            state,
        })
    }

    /// The plan of `desired` against what this deployment applied, from one
    /// read. Writes nothing.
    pub fn plan_project(&mut self, desired: &Desired) -> Result<ProjectPlan> {
        self.plan_project_at(desired, false)
    }

    /// The plan of `desired` for a target that has no deployment yet,
    /// computed on this deployment, which must be new (nothing applied or
    /// published): every flow and resource is `create`, and the document's
    /// `target.incarnation` is null, so it applies to the deployment later
    /// created for the target, whatever its incarnation, while nothing has
    /// been applied or published there. Writes nothing.
    pub fn plan_project_for_new_deployment(&mut self, desired: &Desired) -> Result<ProjectPlan> {
        self.plan_project_at(desired, true)
    }

    fn plan_project_at(&mut self, desired: &Desired, new_deployment: bool) -> Result<ProjectPlan> {
        require(
            valid_key(&desired.project)
                && valid_key(&desired.target)
                && valid_key(&desired.namespace),
        )?;
        let owner = managed(&desired.project);
        let mut tx = self.store.begin(Intent::Read)?;
        let (deployment, _) = tx.load_deployment()?;
        Self::active(&self.deployment, &deployment)?;
        let state = tx.load_project()?;
        let policy_head = tx.load_policy()?;
        let automations = automation::load_all(&mut tx)?;
        let domains = partitions::load_all(&mut tx)?;
        let bindings = partitions::load_bindings(&mut tx)?;
        let capture = crate::consumers::stored_capture(&mut tx)?;
        let mut planned = Vec::new();
        let mut documents = Map::new();
        let mut warnings = desired.warnings.clone();
        if deployment.namespace != desired.namespace {
            warnings.push(json!({
                "code": "NAMESPACE_DIFFERS",
                "expected": desired.namespace,
                "backend": deployment.namespace,
            }));
        }
        let mut names = std::collections::BTreeSet::new();
        for flow in &desired.flows {
            require(valid_key(&flow.name) && names.insert(flow.name.clone()))?;
            let diagnostics = plan::validate(&flow.plan, &probe_request(), &self.limits);
            if !diagnostics.is_empty() {
                return Err(Error::Invalid(diagnostics));
            }
            let revision = flow.plan.revision();
            let source = flow
                .values
                .iter()
                .find(|value| value.path == "file")
                .and_then(|value| value.value.as_str())
                .unwrap_or("builtin")
                .to_owned();
            let values = sorted(
                with_value(flow.values.clone(), "revision", json!(revision), source),
                &flow.name,
            )?;
            let row = state.flows.iter().find(|row| row.name == flow.name);
            let stored = row
                .map(|row| {
                    let values = stored_values(&row.document).ok_or_else(|| {
                        StoreError::Corrupt(format!("document of flow {}", row.name))
                    })?;
                    Ok::<_, Error>((row.digest.clone(), values, row.changed_generation))
                })
                .transpose()?;
            if stored
                .as_ref()
                .and_then(|(_, values, _)| revision_of(values))
                != Some(&revision)
            {
                documents.insert(revision.clone(), json!(base64(&flow.plan.document())));
            }
            // A stored stream keeps its start: a declared or derived start
            // that differs is a warning, never a change.
            for (stream, start) in order_streams(&flow.plan, &flow.name, &flow.values) {
                let Some(start) = start else { continue };
                if let Some(stored) = tx.load_order_stream(&stream)?
                    && stored.start.as_deref() != Some(start.as_str())
                {
                    warnings.push(json!({
                        "code": crate::order::ORDER_START_DIFFERS,
                        "flow": flow.name,
                        "stream": stream,
                        "start": start,
                        "stored": stored.start,
                        "message": format!(
                            "stream {stream} starts at {}, not {start}: a stored start is \
                             operator state, which no apply moves",
                            stored.start.as_deref().unwrap_or("no position")
                        ),
                    }));
                }
            }
            let mut entry = Planned::new("flow", flow.name.clone(), values, stored);
            Self::capture_extra(
                &mut tx,
                &mut entry,
                &mut warnings,
                Some(&flow.plan),
                &capture,
            )?;
            if let Some(row) = row {
                ownership(&mut entry, &row.managed_by, &owner, desired)?;
                if entry.forced.is_none() && row.state == FlowState::Retired {
                    entry.forced = Some("reactivate");
                }
            }
            planned.push(entry);
        }
        for row in &state.flows {
            if row.managed_by != owner
                || names.contains(&row.name)
                || row.state == FlowState::Retired
            {
                continue;
            }
            match desired.on_missing {
                OnMissing::Ignore => {}
                OnMissing::Warn => warnings.push(json!({
                    "code": "FLOW_MISSING",
                    "flow": row.name,
                    "unfinished_runs": tx.load_flow_usage(&row.name)?.unfinished_runs,
                })),
                OnMissing::Retire => {
                    let values = stored_values(&row.document).ok_or_else(|| {
                        StoreError::Corrupt(format!("document of flow {}", row.name))
                    })?;
                    if values
                        .iter()
                        .any(|value| value.path == "protect" && value.value == json!(true))
                    {
                        return Err(refusal(
                            FLOW_PROTECTED,
                            format!(
                                "flow {} is protected (flows.settings.{}.protect) and is no \
                                 longer in the project, so this plan would retire it; declare \
                                 it again, or apply protect: false before removing it",
                                row.name, row.name
                            ),
                        ));
                    }
                    let usage = tx.load_flow_usage(&row.name)?;
                    let stored = (row.digest.clone(), values.clone(), row.changed_generation);
                    let mut entry = Planned::new("flow", row.name.clone(), values, Some(stored));
                    entry.forced = Some("retire");
                    entry
                        .extra
                        .insert("unfinished_runs".into(), json!(usage.unfinished_runs));
                    entry
                        .extra
                        .insert("open_holds".into(), json!(usage.open_holds));
                    entry
                        .extra
                        .insert("once_admissions".into(), json!(usage.once_admissions));
                    entry.extra.insert(
                        "automations".into(),
                        automation::of_flow(&mut tx, &automations, &row.name)?,
                    );
                    Self::capture_extra(&mut tx, &mut entry, &mut warnings, None, &capture)?;
                    planned.push(entry);
                }
            }
        }
        // The routing policy: its revision is a derived value, and its stored
        // counterpart is the current policy generation however it was
        // published.
        let diagnostics = desired.policy.validate();
        if !diagnostics.is_empty() {
            return Err(Error::Invalid(diagnostics));
        }
        let policy_revision = desired.policy.revision();
        let limit_rows = tx.load_limits()?;
        let mut resources: Vec<(ResourceKind, String, Vec<Value>)> = desired
            .resources
            .iter()
            .map(|resource| {
                (
                    resource.kind,
                    resource.name.clone(),
                    resource.values.clone(),
                )
            })
            .collect();
        require(
            desired
                .resources
                .iter()
                .all(|resource| resource.kind != ResourceKind::RoutePolicy),
        )?;
        resources.push((
            ResourceKind::RoutePolicy,
            SINGLETON.to_owned(),
            with_value(
                desired.policy_values.clone(),
                "revision",
                json!(policy_revision),
                "builtin".to_owned(),
            ),
        ));
        resources.sort_by(|a, b| (a.0, &a.1).cmp(&(b.0, &b.1)));
        if resources
            .windows(2)
            .any(|pair| (pair[0].0, &pair[0].1) == (pair[1].0, &pair[1].1))
            || resources.iter().any(|(_, name, _)| !valid_key(name))
        {
            return Err(refusal(
                "PROJECT_INVALID",
                "a resource is repeated or misnamed",
            ));
        }
        for (kind, name, values) in resources {
            let values = sorted(values, &format!("{} {name}", kind.as_str()))?;
            let row = state
                .resources
                .iter()
                .find(|row| row.kind == kind && row.name == name);
            let mut forced = None;
            let mut stored = row
                .map(|row| {
                    let values = stored_values(&row.document).ok_or_else(|| {
                        StoreError::Corrupt(format!("document of resource {}", row.name))
                    })?;
                    Ok::<_, Error>((row.digest.clone(), values, row.changed_generation))
                })
                .transpose()?;
            if kind == ResourceKind::RoutePolicy {
                let current = policy_head
                    .as_ref()
                    .map(|head| head.policy.revision.clone());
                if let Some(current) = &current {
                    // A policy published by hand before any project managed
                    // it is adopted; one published over the project's own
                    // (`--override-project`) is drifted. Either shows as a
                    // difference of the derived revision.
                    match row {
                        None => forced = Some("adopt"),
                        Some(row)
                            if row.managed_by == owner
                                && stored
                                    .as_ref()
                                    .and_then(|(_, values, _)| revision_of(values))
                                    != Some(current.as_str()) =>
                        {
                            forced = Some("drifted");
                        }
                        Some(_) => {}
                    }
                    let (generation, values) = match stored.take() {
                        Some((_, values, generation)) => (generation, values),
                        None => (0, Vec::new()),
                    };
                    let values = with_value(values, "revision", json!(current), "stored".into());
                    let values = sorted(values, "stored route policy")?;
                    stored = Some((values_digest(&values), values, generation));
                }
                if current.as_deref() != Some(&policy_revision) {
                    documents.insert(
                        policy_revision.clone(),
                        json!(base64(desired.policy.canonical().as_bytes())),
                    );
                }
            }
            if kind == ResourceKind::Limit {
                crate::limits::definition(&name, &values)?;
            }
            // A limit the project retired and declares again bounds again.
            let retired = kind == ResourceKind::Limit
                && row.is_some()
                && limit_rows.iter().any(|limit| {
                    limit.name == name && limit.state == flow_store_api::limits::LimitState::Retired
                });
            let mut entry = Planned::new(kind.as_str(), name, values, stored);
            entry.forced = forced;
            if retired {
                entry.forced = Some("reactivate");
            }
            if entry.forced == Some("adopt") {
                entry
                    .extra
                    .insert("managed_by".into(), json!(MANAGED_DIRECT));
            }
            if let Some(row) = row {
                ownership(&mut entry, &row.managed_by, &owner, desired)?;
            }
            planned.push(entry);
        }
        automation::plan(
            &mut tx,
            desired,
            &owner,
            &automations,
            &mut planned,
            &mut warnings,
        )?;
        partitions::plan(
            &mut tx,
            desired,
            &owner,
            &domains,
            &mut planned,
            &mut warnings,
        )?;
        partitions::plan_bindings(desired, &owner, &bindings, &mut planned)?;
        // A limit this project applied and no longer declares is retired:
        // it bounds nothing from then on. Its holders and waiters are
        // counted for the plan's reader.
        for row in &state.resources {
            if row.kind != ResourceKind::Limit
                || row.managed_by != owner
                || planned
                    .iter()
                    .any(|entry| entry.kind == row.kind.as_str() && entry.name == row.name)
                || !limit_rows.iter().any(|limit| {
                    limit.name == row.name
                        && limit.state == flow_store_api::limits::LimitState::Active
                })
            {
                continue;
            }
            let values = stored_values(&row.document)
                .ok_or_else(|| StoreError::Corrupt(format!("document of resource {}", row.name)))?;
            let usage = tx.load_limit_usage(&row.name)?;
            let stored = (row.digest.clone(), values.clone(), row.changed_generation);
            let mut entry = Planned::new(
                crate::limits::ACTION_KIND,
                row.name.clone(),
                values,
                Some(stored),
            );
            entry.forced = Some("retire");
            entry
                .extra
                .insert("holders".into(), json!(usage.reserved + usage.held));
            entry.extra.insert("waiting".into(), json!(usage.waiting));
            planned.push(entry);
        }
        for row in &state.resources {
            // A retired limit stays stored and is not missing.
            if row.managed_by == owner
                && row.kind != ResourceKind::Limit
                && !planned
                    .iter()
                    .any(|entry| entry.kind == row.kind.as_str() && entry.name == row.name)
            {
                warnings.push(json!({
                    "code": "RESOURCE_MISSING",
                    "kind": row.kind.as_str(),
                    "name": row.name,
                }));
            }
        }
        let desired_digest = blob_digest(
            format!(
                "rflow/project-desired/v1\0{}",
                canonical(&json!({
                    "project": desired.project,
                    "entries": planned
                        .iter()
                        .map(|entry| json!([entry.kind, entry.name, entry.digest]))
                        .collect::<Vec<_>>(),
                }))
            )
            .as_bytes(),
        );
        let (incarnation, base) = base(
            &deployment,
            &state,
            policy_head.as_ref(),
            &automations,
            &domains,
            &bindings,
        );
        if new_deployment && !new_base(&base) {
            return Err(refusal(
                "PROJECT_PLAN_STALE",
                "the deployment a plan for a new target is computed on must be new",
            ));
        }
        let incarnation = if new_deployment {
            Json::Null
        } else {
            incarnation
        };
        let changes = planned
            .iter()
            .filter(|entry| entry.action() != "none")
            .count();
        let mut document = Map::new();
        document.insert("schema".into(), json!(PLAN_SCHEMA));
        document.insert("project".into(), json!(desired.project));
        document.insert(
            "target".into(),
            json!({
                "name": desired.target,
                "namespace": deployment.namespace,
                "incarnation": incarnation,
            }),
        );
        document.insert("base".into(), base);
        document.insert("desired_digest".into(), json!(desired_digest));
        document.insert("changes".into(), json!(changes));
        document.insert(
            "actions".into(),
            Json::Array(planned.iter().map(Planned::json).collect()),
        );
        document.insert("warnings".into(), Json::Array(warnings));
        document.insert("documents".into(), Json::Object(documents));
        let digest = plan_digest(&document);
        document.insert("plan_digest".into(), json!(digest));
        let mut bytes = canonical(&Json::Object(document)).into_bytes();
        bytes.push(b'\n');
        Ok(ProjectPlan {
            document: bytes,
            plan_digest: digest,
            changes,
        })
    }

    /// Apply a plan document in one transaction under the deployment lock.
    /// `PROJECT_PLAN_DIGEST` if the document is not the one planned,
    /// `PROJECT_PLAN_STALE` if the deployment moved since; an applied plan
    /// replays. `actor` and `source_ref` are recorded as given.
    pub fn apply_project(
        &mut self,
        document: &[u8],
        actor: Option<&str>,
        source_ref: Option<&str>,
    ) -> Result<Applied> {
        let parsed = Checked::parse(document)?;
        let owner = managed(&parsed.project);
        let mut tx = self.store.begin(Intent::Write)?;
        let (deployment, now_ms) = tx.lock_deployment()?;
        Self::active(&self.deployment, &deployment)?;
        if let Some(row) = tx.load_project_revision(&parsed.plan_digest)? {
            let policy = tx.load_policy()?;
            return Ok(Applied {
                generation: row.generation,
                plan_digest: parsed.plan_digest,
                replayed: true,
                changes: 0,
                policy_generation: policy.map_or(0, |head| head.policy.generation),
            });
        }
        let state = tx.load_project()?;
        let policy_head = tx.load_policy()?;
        let automations = automation::load_all(&mut tx)?;
        let domains = partitions::load_all(&mut tx)?;
        let bindings = partitions::load_bindings(&mut tx)?;
        let (incarnation, base) = base(
            &deployment,
            &state,
            policy_head.as_ref(),
            &automations,
            &domains,
            &bindings,
        );
        // A plan for a target that had no deployment (null incarnation)
        // applies to whichever deployment was created for it, while nothing
        // has been applied or published there.
        let same_deployment = incarnation == parsed.incarnation
            || (parsed.incarnation.is_null() && new_base(&parsed.base));
        if !same_deployment || base != parsed.base {
            return Err(refusal(
                "PROJECT_PLAN_STALE",
                "the deployment changed since this plan was computed; plan again",
            ));
        }
        let generation = state.head.as_ref().map_or(0, |head| head.generation) + 1;
        let mut policy_generation = policy_head
            .as_ref()
            .map_or(0, |head| head.policy.generation);
        let mut mutations = Vec::new();
        let mut changes = 0;
        // Limit rows are lock 11: written after the domain rows.
        let limit_rows = tx.load_limits()?;
        let mut limit_writes = Vec::new();
        let mut consumer_writes = Vec::new();
        // Domain rows are lock 10: taken last, by name, after the loop.
        let mut domain_actions = Vec::new();
        // Asset bindings follow the domains they name.
        let mut binding_actions = Vec::new();
        // The streams of the applied flows' ordered tasks (lock 9), by
        // name, with the start each would be created at.
        let mut streams: BTreeMap<String, Option<String>> = BTreeMap::new();
        for action in &parsed.actions {
            if action.action == "none" {
                continue;
            }
            changes += 1;
            if action.kind == partitions::ACTION_KIND {
                domain_actions.push(action);
                continue;
            }
            if action.kind == partitions::ASSET_ACTION_KIND {
                if action.action == "retire" {
                    return Err(refusal(
                        "PROJECT_PLAN_DIGEST",
                        "an asset partition binding is never retired",
                    ));
                }
                binding_actions.push(action);
                continue;
            }
            let digest = values_digest(&action.values);
            let document = values_document(&action.values);
            if action.kind == "flow" && action.action == "retire" {
                // The row keeps its revision and values: unfinished runs
                // continue on their own revision, and its limit holds.
                let stored = state
                    .flows
                    .iter()
                    .find(|row| row.name == action.name && row.managed_by == owner)
                    .ok_or_else(|| {
                        refusal("PROJECT_PLAN_DIGEST", "a retired flow is not stored")
                    })?;
                mutations.push(Mutation::PutFlow {
                    expect_generation: Some(stored.changed_generation),
                    row: FlowRow {
                        state: FlowState::Retired,
                        digest,
                        document,
                        changed_generation: generation,
                        ..stored.clone()
                    },
                });
                continue;
            }
            if let Some(kind) = AutomationKind::parse(&action.kind) {
                mutations.extend(automation::apply(
                    &mut tx, action, kind, &owner, generation, now_ms,
                )?);
                continue;
            }
            if action.kind == crate::limits::ACTION_KIND {
                // The resource row carries the definition as declared; the
                // limit row is what a claim reads. A retired limit keeps
                // both, and its row stops bounding.
                let definition = match action.action.as_str() {
                    "retire" => None,
                    _ => Some(crate::limits::definition(&action.name, &action.values)?),
                };
                let stored = state
                    .resources
                    .iter()
                    .find(|row| row.kind == ResourceKind::Limit && row.name == action.name);
                if definition.is_none() && stored.is_none() {
                    return Err(refusal(
                        "PROJECT_PLAN_DIGEST",
                        "a retired limit is not stored",
                    ));
                }
                mutations.push(Mutation::PutResource {
                    expect_generation: stored.map(|row| row.changed_generation),
                    row: ResourceRow {
                        kind: ResourceKind::Limit,
                        name: action.name.clone(),
                        digest,
                        document,
                        managed_by: owner.clone(),
                        changed_generation: generation,
                    },
                });
                limit_writes.extend(crate::limits::applied(
                    limit_rows.iter().find(|row| row.name == action.name),
                    &action.name,
                    definition.as_ref(),
                    now_ms,
                ));
                continue;
            }
            if action.action == "retire" {
                return Err(refusal(
                    "PROJECT_PLAN_DIGEST",
                    "only a flow, an automation, a partition domain or a limit is retired",
                ));
            }
            if action.kind == "flow" {
                let stored = state.flows.iter().find(|row| row.name == action.name);
                let revision = revision_of(&action.values)
                    .ok_or_else(|| refusal("PROJECT_PLAN_DIGEST", "a flow has no revision"))?
                    .to_owned();
                if let Some(body) = parsed.documents.get(&revision) {
                    mutations.push(Mutation::InsertPlan {
                        revision: revision.clone(),
                        document: body.clone(),
                    });
                } else if tx.load_plan(&revision)?.is_none() {
                    return Err(refusal(
                        "PROJECT_PLAN_DIGEST",
                        format!(
                            "flow {} names a plan the document does not carry",
                            action.name
                        ),
                    ));
                }
                let body = match parsed.documents.get(&revision) {
                    Some(body) => Some(body.clone()),
                    None => tx.load_plan(&revision)?,
                };
                if let Some(plan) = body.as_deref().and_then(PlanSpec::parse) {
                    for (stream, start) in order_streams(&plan, &action.name, &action.values) {
                        streams.entry(stream).or_insert(start);
                    }
                    // Each consumer port's consumer exists from the apply
                    // on, so the versions it reads are kept before its
                    // first run.
                    consumer_writes.extend(crate::consumers::register(
                        &mut tx,
                        &plan,
                        &action.name,
                        now_ms,
                    )?);
                }
                mutations.push(Mutation::PutFlow {
                    expect_generation: stored.map(|row| row.changed_generation),
                    row: FlowRow {
                        name: action.name.clone(),
                        revision,
                        state: FlowState::Active,
                        managed_by: owner.clone(),
                        digest,
                        document,
                        changed_generation: generation,
                    },
                });
                continue;
            }
            let kind = ResourceKind::parse(&action.kind)
                .ok_or_else(|| refusal("PROJECT_PLAN_DIGEST", "unknown resource kind"))?;
            if kind == ResourceKind::RoutePolicy {
                let revision = revision_of(&action.values)
                    .ok_or_else(|| refusal("PROJECT_PLAN_DIGEST", "the policy has no revision"))?;
                if policy_head
                    .as_ref()
                    .map(|head| head.policy.revision.as_str())
                    != Some(revision)
                {
                    let body = parsed.documents.get(revision).ok_or_else(|| {
                        refusal("PROJECT_PLAN_DIGEST", "the plan does not carry its policy")
                    })?;
                    let spec = PolicySpec::parse(body).map_err(|error| {
                        refusal("PROJECT_PLAN_DIGEST", format!("policy document: {error}"))
                    })?;
                    let diagnostics = spec.validate();
                    if !diagnostics.is_empty() {
                        return Err(Error::Invalid(diagnostics));
                    }
                    policy_generation += 1;
                    let (policy, groups) = spec.rows(policy_generation, now_ms);
                    mutations.push(Mutation::InsertPolicy(policy));
                    mutations.extend(groups.into_iter().map(Mutation::InsertTaskGroup));
                }
            }
            let stored = state
                .resources
                .iter()
                .find(|row| row.kind == kind && row.name == action.name);
            mutations.push(Mutation::PutResource {
                expect_generation: stored.map(|row| row.changed_generation),
                row: ResourceRow {
                    kind,
                    name: action.name.clone(),
                    digest,
                    document,
                    managed_by: owner.clone(),
                    changed_generation: generation,
                },
            });
        }
        for (stream, start) in streams {
            if tx.load_order_stream(&stream)?.is_none() {
                let start = start.unwrap_or_else(|| crate::order::position_at(now_ms));
                mutations.push(crate::order::new_stream(stream, Some(start), now_ms));
            }
        }
        mutations.extend(partitions::apply(
            &mut tx,
            &mut domain_actions,
            &owner,
            generation,
            now_ms,
        )?);
        mutations.extend(partitions::apply_bindings(
            &mut tx,
            &mut binding_actions,
            &owner,
            generation,
        )?);
        mutations.extend(limit_writes);
        mutations.extend(consumer_writes);
        mutations.push(Mutation::InsertProjectRevision(ProjectRevisionRow {
            generation,
            project: parsed.project.clone(),
            plan_digest: parsed.plan_digest.clone(),
            desired_digest: parsed.desired_digest.clone(),
            document: parsed.record,
            actor: actor.map(str::to_owned),
            source_ref: source_ref.map(str::to_owned),
            applied_at_ms: now_ms,
        }));
        tx.apply(mutations)?;
        committed(tx)?;
        Ok(Applied {
            generation,
            plan_digest: parsed.plan_digest,
            replayed: false,
            changes,
            policy_generation,
        })
    }

    /// Admit a run of the registered flow `flow`: of the revision its `flow`
    /// row names now, or, for a run that exists, of the revision it was
    /// admitted with (a replay or a continued submission). The run records
    /// the flow name.
    pub fn submit_flow(&mut self, flow: &str, request: &RunRequest) -> Result<Submitted> {
        require(valid_key(flow))?;
        let mut tx = self.store.begin(Intent::Read)?;
        let existing = match &request.run {
            Some(run) if valid_key(run) => tx.load_submit_context(run)?.run,
            _ => None,
        };
        let replay = existing.is_some();
        let revision = match existing {
            Some(row) if row.flow.as_deref() == Some(flow) => row.revision,
            Some(_) => return Err(Rejection::Conflict.into()),
            None => match tx.load_flow(flow)? {
                Some(row) if row.state == FlowState::Active => row.revision,
                Some(_) => return Err(retired(flow)),
                None => {
                    return Err(refusal(
                        "FLOW_NOT_REGISTERED",
                        format!("no applied project registers flow {flow}"),
                    ));
                }
            },
        };
        let document = tx
            .load_plan(&revision)?
            .ok_or_else(|| StoreError::Corrupt(format!("plan {revision} of flow {flow}")))?;
        let plan = PlanSpec::parse(&document)
            .filter(|plan| plan.revision() == revision)
            .ok_or_else(|| StoreError::Corrupt(format!("plan {revision} of flow {flow}")))?;
        // An evaluator flow runs only as its automation's current
        // evaluation: the automation of the flow's name names the run.
        if let Some(evaluator) = plan.evaluator
            && !replay
        {
            let current = match evaluator {
                // Recovery evaluators: begin
                // A recovery evaluator has one request per hold: the run
                // is the request's, and its hold is still open.
                crate::Evaluator::Recovery => {
                    match crate::automation::recovery::requested(&mut tx, flow, request)? {
                        Some(true) => true,
                        Some(false) => {
                            return Err(refusal(
                                crate::automation::recovery::HOLD_CLOSED,
                                format!(
                                    "the hold recovery evaluator {flow} was asked about is \
                                     closed; it is not evaluated"
                                ),
                            ));
                        }
                        None => false,
                    }
                }
                // Recovery evaluators: end
                crate::Evaluator::Sensor => tx.load_automation(flow)?.is_some_and(|row| {
                    row.kind == evaluator.automation()
                        && row.evaluation_run.is_some()
                        && row.evaluation_run == request.run
                }),
            };
            if !current {
                return Err(refusal(
                    crate::automation::sensor::FLOW_IS_EVALUATOR,
                    format!(
                        "flow {flow} is the evaluator of {} {flow}: only its evaluations \
                         run it (rflow sensors evaluate {flow} --dry-run runs the body \
                         without recording anything)",
                        evaluator.as_str()
                    ),
                ));
            }
        }
        drop(tx);
        self.submit_linked(&plan, request, None, Some(flow))
            .map(|(submitted, _)| submitted)
    }

    /// Up to `limit` automations of `kind` with name greater than `after`,
    /// by name, from one read (`rflow schedules list`).
    pub fn list_automations(
        &mut self,
        kind: AutomationKind,
        after: Option<&str>,
        limit: u32,
    ) -> Result<Vec<AutomationRow>> {
        require(after.is_none_or(valid_key) && (1..=MAX_DISCOVERY_PAGE).contains(&limit))?;
        let mut tx = self.store.begin(Intent::Read)?;
        let mut out = Vec::new();
        let mut cursor = after.map(str::to_owned);
        loop {
            let page = tx.load_automations(cursor.as_deref(), MAX_DISCOVERY_PAGE)?;
            let full = page.len() == MAX_DISCOVERY_PAGE as usize;
            cursor = page.last().map(|row| row.name.clone());
            for row in page {
                if row.kind == kind {
                    out.push(row);
                    if out.len() == limit as usize {
                        return Ok(out);
                    }
                }
            }
            if !full {
                return Ok(out);
            }
        }
    }

    /// One automation with up to `limit` of its requests after key `after`
    /// and its latest `limit` evaluations, from one read; `None` when there
    /// is none of that name. [`Self::show_schedule`] adds next ticks.
    pub fn show_automation(
        &mut self,
        name: &str,
        after: Option<&str>,
        limit: u32,
    ) -> Result<Option<AutomationView>> {
        self.show_schedule(name, after, limit, 0)
    }

    /// [`Self::show_automation`] (`rflow schedules show`); for a schedule
    /// also the requests its latest evaluations decided, newest first, the
    /// rows recorded ahead of the cursor (operator skips), and its next
    /// `next` ticks after the later of now and its cursor.
    pub fn show_schedule(
        &mut self,
        name: &str,
        after: Option<&str>,
        limit: u32,
        next: u32,
    ) -> Result<Option<AutomationView>> {
        require(
            valid_key(name)
                && after.is_none_or(valid_key)
                && (1..=MAX_DISCOVERY_PAGE).contains(&limit)
                && next <= crate::automation::schedule::MAX_NEXT_TICKS,
        )?;
        let mut tx = self.store.begin(Intent::Read)?;
        let Some(row) = tx.load_automation(name)? else {
            return Ok(None);
        };
        let (_, now_ms) = tx.load_deployment()?;
        let mut requests = tx.load_requests(name, after, limit)?;
        let mut outstanding = tx.load_open_requests(name, MAX_DISCOVERY_PAGE)?;
        // A dispatched request's outcome is recorded at the automation's
        // next evaluation; until then the view reads it from the run, so a
        // request whose run finished is not counted open.
        settle_view(&mut tx, &mut outstanding, now_ms)?;
        outstanding.retain(|request| request.outcome.is_none());
        settle_view(&mut tx, &mut requests, now_ms)?;
        let open = outstanding.len();
        // Why the first `limit` outstanding runs of a schedule or a backfill
        // wait: their flow's run limit, or an order or a gate.
        let mut waiting = Vec::new();
        if matches!(
            row.kind,
            AutomationKind::Schedule | AutomationKind::Backfill
        ) {
            for request in outstanding.iter().take(limit as usize) {
                let Some(run) = &request.run else {
                    continue;
                };
                for wait in Self::run_waits(&mut tx, run)? {
                    waiting.push(RequestWait {
                        key: request.key.clone(),
                        run: run.clone(),
                        wait,
                    });
                }
            }
        }
        let mut evaluations =
            tx.load_evaluations(name, Some(row.evaluation - i64::from(limit)), limit)?;
        let mut budget = MAX_DISCOVERY_PAGE as usize;
        for evaluation in evaluations.iter_mut().rev() {
            annotate_refused(&mut tx, name, evaluation, &mut budget)?;
        }
        let mut recent: Vec<AutomationRequestRow> = Vec::new();
        let mut ahead = Vec::new();
        let mut upcoming = Ok(Vec::new());
        if row.kind == AutomationKind::Schedule {
            // The keys each evaluation decided or found recorded (an
            // operator skip), newest evaluation first.
            'evaluations: for evaluation in evaluations.iter().rev() {
                let explanation: Json =
                    serde_json::from_str(&evaluation.explanation).unwrap_or(Json::Null);
                let skipped = explanation["skipped"].as_array().into_iter().flatten();
                let listed = |field: &str| explanation[field].as_array().into_iter().flatten();
                let mut keys: Vec<&str> = listed("requested")
                    .chain(listed("recorded"))
                    .chain(skipped.map(|entry| &entry["key"]))
                    .filter_map(Json::as_str)
                    .collect();
                keys.sort_unstable_by(|a, b| b.cmp(a));
                for key in keys {
                    if recent.len() == limit as usize {
                        break 'evaluations;
                    }
                    if valid_key(key)
                        && !recent.iter().any(|request| request.key == key)
                        && let Some(request) = tx.load_request(name, key)?
                    {
                        recent.push(request);
                    }
                }
            }
            let cursor_ms = row
                .cursor
                .as_deref()
                .and_then(|cursor| cursor.parse::<i64>().ok())
                .unwrap_or(row.changed_at_ms);
            // A tick at exactly now is still to come.
            let from_ms = cursor_ms.max(now_ms - 1);
            let from = flow_core::tick::key(cursor_ms.div_euclid(1000));
            ahead = tx.load_requests(name, Some(&from), limit)?;
            upcoming = crate::automation::schedule::upcoming(&row, from_ms, next);
        }
        settle_view(&mut tx, &mut recent, now_ms)?;
        Ok(Some(AutomationView {
            row,
            requests,
            open_requests: open,
            evaluations,
            recent,
            ahead,
            upcoming,
            waiting,
            now_ms,
        }))
    }

    /// These maintenance settings with `worker_idle_ms` from the applied
    /// `retention.workers.idle`, `batch` from the applied
    /// `maintenance.max-items` (at most a discovery page) and `strict` from
    /// the applied `maintenance.strict`, when a project applied them. `forever` never
    /// reaps a registration for being unseen.
    pub fn applied_maintenance(&mut self) -> Result<MaintenanceSettings> {
        let mut settings = self.maintenance;
        let mut tx = self.store.begin(Intent::Read)?;
        let retention = tx.load_resource(ResourceKind::RetentionPolicy, WORKER_RETENTION)?;
        let maintenance = tx.load_resource(ResourceKind::Maintenance, SINGLETON)?;
        drop(tx);
        let value = |row: Option<ResourceRow>, path: &str| {
            row.and_then(|row| stored_values(&row.document))
                .and_then(|values| values.into_iter().find(|value| value.path == path))
                .map(|value| value.value)
        };
        if let Some(idle) =
            value(retention, "idle").and_then(|idle| idle.as_str().and_then(duration_ms))
        {
            settings.worker_idle_ms = idle.unwrap_or(i64::MAX);
        }
        if let Some(items) = value(maintenance.clone(), "max-items").and_then(|n| n.as_u64()) {
            settings.batch = u32::try_from(items)
                .unwrap_or(u32::MAX)
                .clamp(1, MAX_DISCOVERY_PAGE);
        }
        if let Some(strict) = value(maintenance, "strict").and_then(|strict| strict.as_bool()) {
            settings.strict = strict;
        }
        Ok(settings)
    }

    /// The applied `auto-maintenance` of the target the project was applied
    /// to, or `None` when no applied project set it explicitly: the caller
    /// then takes the backend's default (off for SQLite, on for
    /// PostgreSQL). While it is off, no worker claims a maintenance kind
    /// that deletes ([`flow_store_api::MaintenanceKind::deletes`]).
    pub fn applied_automatic(&mut self) -> Result<Option<bool>> {
        let row = self
            .store
            .begin(Intent::Read)?
            .load_resource(ResourceKind::Maintenance, SINGLETON)?;
        Ok(row
            .and_then(|row| stored_values(&row.document))
            .and_then(|values| values.into_iter().find(|value| value.path == "automatic"))
            .and_then(|value| value.value.as_bool()))
    }

    /// The applied worker profile `name` as a capability document (the keys
    /// [`crate::eligibility::WorkerProfile::parse`] reads, plus `slots` and
    /// `idle_exit_ms`), or `None` when no project applied that profile.
    pub fn applied_worker_profile(&mut self, name: &str) -> Result<Option<Json>> {
        let row = self
            .store
            .begin(Intent::Read)?
            .load_resource(ResourceKind::WorkerProfile, name)?;
        let Some(values) = row.and_then(|row| stored_values(&row.document)) else {
            return Ok(None);
        };
        let get = |path: &str| {
            values
                .iter()
                .find(|value| value.path == path)
                .map(|value| value.value.clone())
                .unwrap_or(Json::Null)
        };
        let wall = |path: &str| match get(path) {
            Json::String(text) => duration_ms(&text).flatten().map(Json::from),
            _ => None,
        };
        let selection = |path: &str| match get(path) {
            Json::Object(object) => json!({
                "tasks": object.get("tasks").cloned().unwrap_or(json!([])),
                "groups": object.get("groups").cloned().unwrap_or(json!([])),
            }),
            _ => json!({"tasks": [], "groups": []}),
        };
        let allow = selection("allow");
        let empty = |value: &Json| {
            ["tasks", "groups"]
                .iter()
                .all(|key| value[key].as_array().is_none_or(Vec::is_empty))
        };
        // Always declared (the project default is `all`): a worker started
        // from a named profile runs maintenance under `maintenance.strict`.
        let roles = get("roles");
        // Declared only when the project lists them: an undeclared list
        // lets the worker write every destination.
        let destinations = values
            .iter()
            .find(|value| value.path == "destinations" && value.origin == "explicit")
            .map_or(Json::Null, |value| value.value.clone());
        Ok(Some(json!({
            "allow": if empty(&allow) { Json::Null } else { allow },
            "destinations": destinations,
            "bounds": {"max_wall_ms": wall("bounds.max-wall"), "max_items": get("bounds.max-items")},
            "capabilities": get("capabilities"),
            "exclude": selection("exclude"),
            "idle_exit_ms": wall("bounds.idle-exit"),
            "pools": get("pools"),
            "queues": get("queues"),
            "roles": roles,
            "slots": get("slots"),
        })))
    }
}

/// One automation as `rflow schedules show` reads it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AutomationView {
    pub row: AutomationRow,
    /// A page of its requests, by key.
    pub requests: Vec<AutomationRequestRow>,
    /// Its outstanding requests, counted up to a discovery page.
    pub open_requests: usize,
    /// Its latest evaluations, by number.
    pub evaluations: Vec<AutomationEvaluationRow>,
    /// A schedule's requests its latest evaluations decided, newest first.
    pub recent: Vec<AutomationRequestRow>,
    /// A schedule's requests recorded after its cursor: ticks an operator
    /// skipped ahead of time.
    pub ahead: Vec<AutomationRequestRow>,
    /// A schedule's next ticks after the later of now and its cursor, or
    /// why they cannot be computed.
    pub upcoming: std::result::Result<Vec<flow_core::tick::Tick>, String>,
    /// A schedule's or a backfill's outstanding runs (the first `limit` by
    /// key) whose ready tasks wait: for the flow's active-run limit, or for
    /// an order or a gate (guard 9), each with its reason.
    pub waiting: Vec<RequestWait>,
    /// The database time of the read.
    pub now_ms: i64,
}

/// Add `refused` to an evaluation's explanation as read: each request it
/// `requested` that dispatch then recorded `skipped` because submission
/// refused its partition selection, with the refusal code. The evaluation
/// row is immutable and dispatch decides after it, so the requests' state
/// says. At most `budget` requests are read, over all evaluations shown.
pub(crate) fn annotate_refused<T: Tx + ?Sized>(
    tx: &mut T,
    name: &str,
    evaluation: &mut AutomationEvaluationRow,
    budget: &mut usize,
) -> Result<()> {
    let Ok(mut explanation) = serde_json::from_str::<Json>(&evaluation.explanation) else {
        return Ok(());
    };
    let keys: Vec<String> = explanation["requested"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Json::as_str)
        .filter(|key| valid_key(key))
        .map(str::to_owned)
        .collect();
    let mut refused = Vec::new();
    for key in keys {
        if *budget == 0 {
            break;
        }
        *budget -= 1;
        let Some(request) = tx.load_request(name, &key)? else {
            continue;
        };
        if request.state == RequestState::Skipped
            && request.evaluation == evaluation.evaluation
            && let Some(code) = request.reason.and_then(RequestReason::refusal_code)
        {
            refused.push(json!({"key": key, "code": code}));
        }
    }
    if !refused.is_empty() {
        explanation["refused"] = Json::Array(refused);
        evaluation.explanation = canonical(&explanation);
    }
    Ok(())
}

/// One waiting task of an outstanding request's run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestWait {
    pub key: String,
    pub run: String,
    pub wait: crate::TaskWait,
}

/// The refusal of a new run of the retired flow `flow`.
pub(crate) fn retired(flow: &str) -> Error {
    refusal(
        FLOW_RETIRED,
        format!(
            "flow {flow} is retired: a project no longer declares it; runs already \
             admitted continue, and declaring it again and applying reactivates it"
        ),
    )
}

fn probe_request() -> RunRequest {
    RunRequest {
        run: None,
        parameters: blob_digest(b"project-plan"),
        deadline_at_ms: None,
        max_running: None,
        context: None,
    }
}

struct CheckedAction {
    kind: String,
    name: String,
    action: String,
    values: Vec<Value>,
}

/// A plan document whose digest holds.
struct Checked {
    project: String,
    incarnation: Json,
    base: Json,
    desired_digest: String,
    plan_digest: String,
    actions: Vec<CheckedAction>,
    documents: BTreeMap<String, Vec<u8>>,
    /// The document without its bodies, as `project_revision.document`.
    record: String,
}

impl Checked {
    fn parse(bytes: &[u8]) -> Result<Self> {
        let edited = || {
            refusal(
                "PROJECT_PLAN_DIGEST",
                "the plan file is not the one planned",
            )
        };
        let parsed: Json = serde_json::from_slice(bytes).map_err(|_| edited())?;
        let object = parsed.as_object().ok_or_else(edited)?;
        if object.get("schema") != Some(&json!(PLAN_SCHEMA)) {
            return Err(refusal(
                "PROJECT_PLAN_DIGEST",
                "not an rflow.project-plan/1 document",
            ));
        }
        let digest = object
            .get("plan_digest")
            .and_then(Json::as_str)
            .ok_or_else(edited)?;
        if plan_digest(object) != digest {
            return Err(edited());
        }
        let text = |key: &str| {
            object
                .get(key)
                .and_then(Json::as_str)
                .map(str::to_owned)
                .ok_or_else(edited)
        };
        let project = text("project")?;
        require(valid_key(&project))?;
        let mut documents = BTreeMap::new();
        for (key, body) in object
            .get("documents")
            .and_then(Json::as_object)
            .ok_or_else(edited)?
        {
            let bytes = body.as_str().and_then(unbase64).ok_or_else(edited)?;
            let matches = PlanSpec::parse(&bytes).is_some_and(|plan| plan.revision() == *key)
                || PolicySpec::parse(&bytes).is_ok_and(|policy| policy.revision() == *key);
            if !matches {
                return Err(edited());
            }
            documents.insert(key.clone(), bytes);
        }
        let mut actions = Vec::new();
        for entry in object
            .get("actions")
            .and_then(Json::as_array)
            .ok_or_else(edited)?
        {
            let field = |key: &str| entry.get(key).and_then(Json::as_str).map(str::to_owned);
            let values = entry
                .get("values")
                .and_then(Json::as_array)
                .ok_or_else(edited)?
                .iter()
                .filter(|value| value.get("origin").and_then(Json::as_str) != Some("removed"))
                .map(parse_value)
                .collect::<Option<Vec<_>>>()
                .ok_or_else(edited)?;
            let action = CheckedAction {
                kind: field("kind").ok_or_else(edited)?,
                name: field("name").ok_or_else(edited)?,
                action: field("action").ok_or_else(edited)?,
                values,
            };
            if !matches!(
                action.action.as_str(),
                "create" | "update" | "none" | "adopt" | "drifted" | "reactivate" | "retire"
            ) || field("after").as_deref() != Some(&values_digest(&action.values))
            {
                return Err(edited());
            }
            actions.push(action);
        }
        let mut record = object.clone();
        record.remove("documents");
        Ok(Self {
            project,
            incarnation: object
                .get("target")
                .and_then(|target| target.get("incarnation"))
                .cloned()
                .ok_or_else(edited)?,
            base: object.get("base").cloned().ok_or_else(edited)?,
            desired_digest: text("desired_digest")?,
            plan_digest: digest.to_owned(),
            actions,
            documents,
            record: canonical(&Json::Object(record)),
        })
    }
}

/// The outcome of each dispatched request whose run finished and whose
/// outcome its automation has not recorded yet, read from the run (or its
/// tombstone), as `rflow backfills show` counts it. Writes nothing:
/// `finished_at_ms` stays unset until the next evaluation records it.
fn settle_view<T: Tx>(
    tx: &mut T,
    requests: &mut [AutomationRequestRow],
    now_ms: i64,
) -> Result<()> {
    for request in requests {
        if let (RequestState::Dispatched, Some(run), None) =
            (request.state, &request.run, request.outcome)
        {
            request.outcome =
                crate::automation::admit::run_outcome(tx, run, now_ms)?.map(|(outcome, _)| outcome);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn base64_round_trips() {
        for length in 0..40 {
            let bytes: Vec<u8> = (0..length).map(|n| (n * 37 + 11) as u8).collect();
            let text = base64(&bytes);
            assert_eq!(unbase64(&text), Some(bytes));
        }
        assert_eq!(base64(b"foobar"), "Zm9vYmFy");
        assert_eq!(base64(b"fo"), "Zm8=");
        assert_eq!(unbase64("Zm8"), None);
        assert_eq!(unbase64("Zm9="), None);
    }

    #[test]
    fn canonical_sorts_keys() {
        let value: Json =
            serde_json::from_str(r#"{"b":1,"a":{"d":[1,{"z":0,"y":"é"}],"c":null}}"#).unwrap();
        assert_eq!(
            canonical(&value),
            r#"{"a":{"c":null,"d":[1,{"y":"é","z":0}]},"b":1}"#
        );
    }

    #[test]
    fn durations() {
        assert_eq!(duration_ms("forever"), Some(None));
        assert_eq!(duration_ms("1d"), Some(Some(86_400_000)));
        assert_eq!(duration_ms("90s"), Some(Some(90_000)));
        assert_eq!(duration_ms("0d"), None);
        assert_eq!(duration_ms("d"), None);
    }
}
