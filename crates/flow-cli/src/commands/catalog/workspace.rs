//! Multi-run workspace catalog (R32-M5-02 / M5-04) as the versioned
//! `rustflow.read/2` read model: canonical paged collections, point-read
//! resources and paged relations for deployments, runs, invocations,
//! attempts, tasks, workers, assets, partitions, materializations,
//! completed-empty coverage records, check results, recovery holds,
//! automations and their evaluations, and lineage edges, from up to eight
//! native sources of one workspace. Each source is read in a single
//! read-only snapshot; all are sealed together in one static generation.
//! Derived files (two-level ID indexes, search, facets, lineage adjacency,
//! rollups and asset summaries) are rebuildable views and never authority.
//!
//! IDs are the native public identities, unchanged; relationships are typed
//! refs. A ref carries `deployment` (the incarnation) where the native ID is
//! only unique within one deployment. Every body is what a live
//! `GET /v1/...` could return; bodies are packed (see `files`) and cursors
//! are opaque.
//! Facts the native store does not record (attempt lifecycle instants before
//! the lifecycle records, run job, automation specs, ...) are `null`.
use super::*;
use flow_store::native_task::{
    CatalogWorkspaceAttempt, CatalogWorkspaceEdge, CatalogWorkspacePartition,
    CatalogWorkspaceSchema, CatalogWorkspaceSource, WorkspaceAttemptState,
    WorkspaceInvocationState, WorkspaceOutputKind,
};
use std::collections::{BTreeMap, BTreeSet};

mod capture;
mod derived;
mod files;
#[cfg(test)]
use files::ReadStage;
use files::{BodyId, Files, IndexRow, cursor};
use files::{ReadHead, crash_point};

pub(super) const MAX_SOURCES: usize = 8;
/// Rows per canonical collection page and per relation page (pages are also
/// bounded to about 192 KiB).
const PAGE_ROWS: usize = 500;
const RELATION_ROWS: usize = 200;
const DAY_MS: i64 = 86_400_000;
const SELECTION: &str = "rustflow.sqlite-workspace-catalog/1";
const FORMAT_VERSION: &str = "2.3";
const INVALID: Error = Error("INVALID_CATALOG_PAGE");
const UNAVAILABLE: Error = Error("CATALOG_SELECTION_UNAVAILABLE");

/// RFC 3339 UTC instant with millisecond precision from Unix milliseconds.
pub(super) fn instant(ms: u64) -> Result<String, Error> {
    let secs = ms / 1000;
    let days = i64::try_from(secs / 86_400).map_err(|_| INVALID)?;
    let rem = secs % 86_400;
    // Civil date from days since 1970-01-01 (proleptic Gregorian).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    if !(1970..=9999).contains(&year) {
        return Err(INVALID);
    }
    Ok(format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}.{:03}Z",
        rem / 3600,
        rem % 3600 / 60,
        rem % 60,
        ms % 1000
    ))
}

/// A recorded instant or `null`; a recorded value outside the read model's
/// range refuses the export rather than being dropped.
fn at(ms: Option<i64>) -> Result<Value, Error> {
    match ms {
        None => Ok(Value::Null),
        Some(ms) => Ok(json!(instant(u64::try_from(ms).map_err(|_| INVALID)?)?)),
    }
}

fn span(from: Option<i64>, to: Option<i64>) -> Value {
    match (from, to) {
        (Some(from), Some(to)) if to >= from => json!(to - from),
        _ => Value::Null,
    }
}

/// Map a normalized native attempt state once to the public lifecycle.
fn attempt_status(
    state: WorkspaceAttemptState,
    accepted: Option<bool>,
) -> Result<&'static str, Error> {
    Ok(match (state, accepted) {
        (WorkspaceAttemptState::Accepted, Some(true)) => "succeeded",
        (WorkspaceAttemptState::Accepted, Some(false)) => "failed",
        // Failed and a retry was scheduled.
        (WorkspaceAttemptState::RetryFailed, None) => "failed",
        // The lease expired before acceptance: effects are unknown.
        (WorkspaceAttemptState::Expired, None) => "unknown_effects",
        // Held for recovery.
        (WorkspaceAttemptState::Held, None) => "blocked",
        (WorkspaceAttemptState::Dispatch, None) => "running",
        (WorkspaceAttemptState::Deferred, None) => "deferred",
        _ => return Err(UNAVAILABLE),
    })
}

fn input_route(route: &str) -> Result<&'static str, Error> {
    Ok(match route {
        "mapped_window_sink" => "mapped_window_sink",
        "materialization_dag" => "materialization_dag",
        "ordinary_inputs" => "ordinary_inputs",
        "retained_predecessors" => "retained_predecessors",
        "not_retained" => "not_retained",
        _ => return Err(UNAVAILABLE),
    })
}

fn deployment_ref(incarnation: &str) -> Value {
    json!({"type":"deployment","id":incarnation})
}

fn run_ref(incarnation: &str, run: &str) -> Value {
    json!({"type":"run","id":run,"deployment":incarnation})
}

/// An invocation's native identity is the (run, revision, task) triple.
fn invocation_ref(incarnation: &str, id: &flow_model::native_task::InvocationId) -> Value {
    json!({"type":"invocation","deployment":incarnation,"run":id.run,
        "revision":id.revision,"task":id.task})
}

fn attempt_ref(incarnation: &str, attempt: &str) -> Value {
    json!({"type":"attempt","id":attempt,"deployment":incarnation})
}

fn worker_ref(incarnation: &str, worker: &str) -> Value {
    json!({"type":"worker","id":worker,"deployment":incarnation})
}

fn task_ref(incarnation: &str, task: &str) -> Value {
    json!({"type":"task","id":task,"deployment":incarnation})
}

fn asset_ref(id: &str) -> Value {
    json!({"type":"asset","id":id})
}

/// Unique derived-index key of a ref: the native ID (the task for an
/// invocation) followed by `/`-joined qualifiers. Native keys never contain
/// `/`, so a reader finds every deployment's resource by the `<id>/` prefix.
pub(super) fn index_key(reference: &Value) -> String {
    let s = |k: &str| reference[k].as_str().unwrap_or_default();
    match s("type") {
        "invocation" => format!(
            "{}/{}/{}/{}",
            s("task"),
            s("run"),
            s("deployment"),
            s("revision")
        ),
        "deployment" | "asset" => s("id").to_owned(),
        _ => format!("{}/{}", s("id"), s("deployment")),
    }
}

fn digest_id(prefix: &str, parts: &Value) -> Result<String, Error> {
    let bytes = serde_json::to_vec(parts).map_err(|_| INVALID)?;
    Ok(format!("{prefix}:{}", identity::blob_digest(&bytes)))
}

/// A lineage edge to list: its ID digest, then (source, edge index) for an
/// invocation edge or None and the index of a produced edge.
type LineageRow = ([u8; 32], Option<(usize, usize)>, usize);

/// The digest of a `lineage_edge:sha256:<hex>` ID.
fn id_digest(id: &Value) -> Result<[u8; 32], Error> {
    let hex = id
        .as_str()
        .and_then(|id| id.strip_prefix("lineage_edge:sha256:"))
        .filter(|h| h.len() == 64)
        .ok_or(INVALID)?;
    let mut out = [0; 32];
    for (k, byte) in out.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&hex[2 * k..2 * k + 2], 16).map_err(|_| INVALID)?;
    }
    Ok(out)
}

fn lineage_edge(incarnation: &str, edge: &CatalogWorkspaceEdge) -> Result<Value, Error> {
    let (layer, evidence) = match &edge.input {
        Some(parameter) => (
            "execution",
            json!({"kind":"data_input","parameter":parameter}),
        ),
        None => ("declared", json!({"kind":"predecessor"})),
    };
    Ok(json!({"type":"lineage_edge",
        "id":digest_id("lineage_edge", &json!([incarnation, edge.consumer_commit, edge.input,
            edge.upstream_commit]))?,
        "deployment":deployment_ref(incarnation),
        "from":invocation_ref(incarnation, &edge.upstream),"from_commit":edge.upstream_commit,
        "to":invocation_ref(incarnation, &edge.consumer),"to_commit":edge.consumer_commit,
        "layer":layer,"evidence":evidence,
        "confidence":if edge.input.is_some() {"verified"} else {"declared"}}))
}

/// One source with its public statuses resolved.
struct Src<'a> {
    s: &'a CatalogWorkspaceSource,
    inc: &'a str,
    route: &'static str,
    /// Per invocation: public status, receipt index, attempts range.
    status: Vec<&'static str>,
    receipt: Vec<Option<usize>>,
    attempts: Vec<std::ops::Range<usize>>,
    /// Per attempt: public status.
    attempt_status: Vec<&'static str>,
    runs: Vec<Run<'a>>,
    /// Edges into each invocation, edges out of each invocation (its
    /// consumers: the impact of its receipt) and outputs of each invocation.
    inputs: BTreeMap<usize, Vec<usize>>,
    consumers: BTreeMap<usize, Vec<usize>>,
    outputs: BTreeMap<usize, Vec<usize>>,
    /// Publish each failed attempt's redacted message beside its class.
    failure_messages: bool,
    /// The consumers given each materialization, by its keyed ID.
    applied: BTreeMap<String, Vec<Value>>,
}

struct Run<'a> {
    name: &'a str,
    invocations: std::ops::Range<usize>,
    status: &'static str,
    created: Option<i64>,
    started: Option<i64>,
    finished: Option<i64>,
    in_window: bool,
}

impl<'a> Src<'a> {
    /// `window`: the earliest creation the days rule keeps and the newest
    /// runs per flow the count rule keeps; `None` keeps every run.
    fn new(s: &'a CatalogWorkspaceSource, window: Option<(i64, u32)>) -> Result<Self, Error> {
        if !s.validate() {
            return Err(UNAVAILABLE);
        }
        let n = s.invocations.len();
        let mut receipt = vec![None; n];
        for (k, r) in s.receipts.iter().enumerate() {
            let at = s
                .invocations
                .binary_search_by(|i| i.id.cmp(&r.invocation))
                .map_err(|_| UNAVAILABLE)?;
            receipt[at] = Some(k);
        }
        let mut attempts = vec![0..0; n];
        let mut start = 0;
        while start < s.attempts.len() {
            let owner = s.attempts[start].invocation;
            let mut end = start;
            while end < s.attempts.len() && s.attempts[end].invocation == owner {
                end += 1;
            }
            attempts[owner] = start..end;
            start = end;
        }
        let mut attempt_status = Vec::with_capacity(s.attempts.len());
        for a in &s.attempts {
            let accepted = receipt[a.invocation]
                .map(|r| &s.receipts[r])
                .filter(|r| r.attempt == a.id)
                .map(|r| r.succeeded);
            attempt_status.push(attempt_status_of(a, accepted)?);
        }
        let mut status = vec![""; n];
        for i in 0..n {
            status[i] = match s.invocations[i].state {
                WorkspaceInvocationState::Accepted => {
                    let r = receipt[i].ok_or(UNAVAILABLE)?;
                    if s.receipts[r].succeeded {
                        "succeeded"
                    } else {
                        "failed"
                    }
                }
                WorkspaceInvocationState::Claimed => "running",
                WorkspaceInvocationState::Held | WorkspaceInvocationState::CancelHeld => "blocked",
                WorkspaceInvocationState::Cancelled => "cancelled",
                WorkspaceInvocationState::RetryWaiting => "retry_waiting",
                WorkspaceInvocationState::DeferralWaiting => "deferred",
                WorkspaceInvocationState::Waiting => "waiting",
                WorkspaceInvocationState::Eligible => "ready",
                WorkspaceInvocationState::Skipped => "skipped",
                WorkspaceInvocationState::UpstreamFailed => "upstream_failed",
                WorkspaceInvocationState::Failed => "failed",
                // The reused success is the bound run's receipt, not this
                // run's: no attempt or receipt of its own.
                WorkspaceInvocationState::Bound => "succeeded",
                WorkspaceInvocationState::Ready => {
                    match attempts[i].clone().last().map(|k| s.attempts[k].state) {
                        Some(WorkspaceAttemptState::RetryFailed) => "retry_waiting",
                        Some(WorkspaceAttemptState::Deferred) => "deferred",
                        // Resolved from predecessors below.
                        _ => "",
                    }
                }
            };
        }
        resolve_ready(s, &mut status)?;
        let mut runs = Vec::new();
        let mut start = 0;
        while start < n {
            let name = s.invocations[start].id.run.as_str();
            let mut end = start;
            while end < n && s.invocations[end].id.run == name {
                end += 1;
            }
            let range = start..end;
            let statuses = &status[range.clone()];
            let any = |set: &[&str]| statuses.iter().any(|x| set.contains(x));
            let tried = range.clone().any(|i| !attempts[i].is_empty());
            let run_status = if any(&["running"]) {
                "running"
            } else if any(&["blocked"]) {
                "blocked"
            } else if any(&["waiting", "ready", "retry_waiting", "deferred", "queued"]) {
                if tried { "running" } else { "queued" }
            } else if any(&["failed", "upstream_failed", "unknown_effects"]) {
                "failed"
            } else if any(&["cancelled"]) {
                "cancelled"
            } else {
                "succeeded"
            };
            let all = |f: &dyn Fn(&CatalogWorkspaceAttempt) -> Option<i64>| {
                range
                    .clone()
                    .flat_map(|i| attempts[i].clone())
                    .map(|k| f(&s.attempts[k]))
                    .collect::<Vec<_>>()
            };
            let created = range
                .clone()
                .filter_map(|i| s.invocations[i].submitted_at_ms)
                .min();
            let started = all(&|a| a.lifecycle.claimed_at_ms)
                .into_iter()
                .flatten()
                .min();
            let ends = all(&|a| a.lifecycle.ended_at_ms);
            let terminal = !matches!(run_status, "running" | "blocked" | "queued");
            let finished = if terminal && !ends.is_empty() && ends.iter().all(Option::is_some) {
                ends.into_iter().flatten().max()
            } else {
                None
            };
            let in_window = match (created, window) {
                (Some(created), Some((from, _))) => created >= from,
                _ => true,
            };
            runs.push(Run {
                name,
                invocations: range,
                status: run_status,
                created,
                started,
                finished,
                in_window,
            });
            start = end;
        }
        if let Some((_, per_flow)) = window {
            keep_newest_per_flow(s, &mut runs, per_flow as usize);
        }
        let mut inputs = BTreeMap::<usize, Vec<usize>>::new();
        let mut consumers = BTreeMap::<usize, Vec<usize>>::new();
        for (k, e) in s.edges.iter().enumerate() {
            let find = |id| {
                s.invocations
                    .binary_search_by(|i| i.id.cmp(id))
                    .map_err(|_| UNAVAILABLE)
            };
            inputs.entry(find(&e.consumer)?).or_default().push(k);
            consumers.entry(find(&e.upstream)?).or_default().push(k);
        }
        let mut outputs = BTreeMap::<usize, Vec<usize>>::new();
        for (k, p) in s.partitions.iter().enumerate() {
            let at = s
                .invocations
                .binary_search_by(|i| i.id.cmp(&p.producer))
                .map_err(|_| UNAVAILABLE)?;
            outputs.entry(at).or_default().push(k);
        }
        Ok(Self {
            s,
            inc: s.deployment.incarnation.as_str(),
            route: input_route(s.data_bindings)?,
            status,
            receipt,
            attempts,
            attempt_status,
            runs,
            inputs,
            consumers,
            outputs,
            failure_messages: false,
            applied: capture::consumers_of(s.deployment.incarnation.as_str(), &s.facts.capture),
        })
    }

    fn invocation(&self, id: &flow_model::native_task::InvocationId) -> Option<usize> {
        self.s.invocations.binary_search_by(|i| i.id.cmp(id)).ok()
    }

    fn attempt_json(&self, k: usize) -> Result<Value, Error> {
        let a = &self.s.attempts[k];
        let inv = &self.s.invocations[a.invocation];
        let accepted = self.receipt[a.invocation]
            .map(|r| &self.s.receipts[r])
            .is_some_and(|r| r.attempt == a.id);
        let l = &a.lifecycle;
        // The class always; the redacted message only when the export opts
        // in, since failure text can quote the task's data.
        let error = match (&l.failure, self.attempt_status[k]) {
            (Some(text), "failed" | "unknown_effects") => {
                use flow_model::native_lifecycle::{bound_failure, failure_class, failure_message};
                let text = bound_failure(text);
                json!({"class":failure_class(&text),
                    "message":failure_message(&text).filter(|_| self.failure_messages)})
            }
            _ => Value::Null,
        };
        let resources = if l.cpu_ms.is_some() || l.peak_rss_bytes.is_some() {
            json!({"cpu_ms":l.cpu_ms,"peak_rss_bytes":l.peak_rss_bytes})
        } else {
            Value::Null
        };
        // Attempt start and finish come from the worker report (worker clock)
        // when recorded; the coordinator's end of dispatch otherwise.
        let started = l.worker_started_at_ms;
        let finished = l.worker_finished_at_ms.or(l.ended_at_ms);
        let clock = |worker: Option<i64>, coordinator: Option<i64>| match (worker, coordinator) {
            (Some(_), _) => json!("worker_reported"),
            (None, Some(_)) => json!("coordinator"),
            _ => Value::Null,
        };
        // The native state the dispatch ended in, mapped once.
        let ended_as = l.ended_as.as_deref().map(|state| match state {
            "expired" => "expired",
            "held" => "held",
            "accepted" | "complete" => "accepted",
            "retry_failed" | "retry_scheduled" => "retry_scheduled",
            "deferred" => "deferred",
            _ => "other",
        });
        Ok(
            json!({"type":"attempt","id":a.id,"deployment":deployment_ref(self.inc),
            "invocation":invocation_ref(self.inc, &inv.id),"number":a.epoch,
            "status":self.attempt_status[k],"accepted":accepted,
            "worker":worker_ref(self.inc, &a.worker),
            "placement_revision":null,
            "ready_at":at(l.ready_at_ms)?,"claimed_at":at(l.claimed_at_ms)?,
            "started_at":at(started)?,"finished_at":at(finished)?,
            "ended_at":at(l.ended_at_ms)?,"ended_as":ended_as,
            "last_renewed_at":at(l.last_renewed_at_ms)?,"renewals":l.renewals,
            "reported":l.reported,
            "worker_started_at":at(l.worker_started_at_ms)?,
            "worker_finished_at":at(l.worker_finished_at_ms)?,
            // Which clock each of started_at, finished_at and duration_ms read.
            "clocks":{"start":clock(started, None),
                "finish":clock(l.worker_finished_at_ms, l.ended_at_ms),
                "duration":clock(l.worker_finished_at_ms.and(started), None)},
            "queue_wait_ms":span(l.ready_at_ms, l.claimed_at_ms),
            "duration_ms":span(started, l.worker_finished_at_ms),
            "retry_failed_at":at(a.retry_failed_at_ms)?,
            "retry_eligible_at":at(a.retry_eligible_at_ms)?,
            "error":error,"resources":resources,"placement":Value::Null}),
        )
    }

    /// Instant the accepted attempt of an invocation was accepted.
    fn accepted_at(&self, n: usize) -> Option<i64> {
        let r = &self.s.receipts[self.receipt[n]?];
        r.cutoff_accepted_at_ms.or_else(|| {
            self.attempts[n]
                .clone()
                .map(|k| &self.s.attempts[k])
                .find(|a| a.id == r.attempt)
                .and_then(|a| a.lifecycle.ended_at_ms)
        })
    }

    fn accepted_attempt(&self, n: usize) -> Option<&str> {
        Some(self.s.receipts[self.receipt[n]?].attempt.as_str())
    }
}

/// The count rule of the window: the newest `per_flow` runs of each flow
/// with a recorded creation are kept, whatever their age. A run's flow is
/// the registered flow it was submitted as, else its first plan revision.
fn keep_newest_per_flow(s: &CatalogWorkspaceSource, runs: &mut [Run<'_>], per_flow: usize) {
    let mut flows = BTreeMap::<&str, Vec<usize>>::new();
    for (ri, run) in runs.iter().enumerate() {
        if run.created.is_none() {
            continue;
        }
        let flow = s.run_flows.get(run.name).map_or_else(
            || s.invocations[run.invocations.start].id.revision.as_str(),
            String::as_str,
        );
        flows.entry(flow).or_default().push(ri);
    }
    for members in flows.values_mut() {
        members.sort_by(|a, b| {
            runs[*b]
                .created
                .cmp(&runs[*a].created)
                .then_with(|| runs[*a].name.cmp(runs[*b].name))
        });
        for ri in members.iter().take(per_flow) {
            runs[*ri].in_window = true;
        }
    }
}

/// The newest instant a source records: the anchor of the days rule, so
/// the window is a function of the evidence and not of the clock it was
/// read at. `None` when the sources record no instant.
fn newest_recorded(sources: &[CatalogWorkspaceSource]) -> Option<i64> {
    sources
        .iter()
        .flat_map(|s| {
            let submitted = s.invocations.iter().filter_map(|i| i.submitted_at_ms);
            let lived = s.attempts.iter().flat_map(|a| {
                let l = &a.lifecycle;
                [l.ready_at_ms, l.claimed_at_ms, l.ended_at_ms]
                    .into_iter()
                    .flatten()
            });
            let accepted = s.receipts.iter().filter_map(|r| r.cutoff_accepted_at_ms);
            submitted.chain(lived).chain(accepted)
        })
        .max()
}

fn attempt_status_of(
    a: &CatalogWorkspaceAttempt,
    accepted: Option<bool>,
) -> Result<&'static str, Error> {
    attempt_status(a.state, accepted)
}

/// Ready invocations: `upstream_failed` when a predecessor can no longer
/// succeed, `ready` when every predecessor succeeded, `waiting` otherwise.
fn resolve_ready(s: &CatalogWorkspaceSource, status: &mut [&'static str]) -> Result<(), Error> {
    let n = s.invocations.len();
    let lookup = |i: usize, task: &str| {
        let id = &s.invocations[i].id;
        s.invocations
            .binary_search_by(|x| {
                (&x.id.run, &x.id.revision, x.id.task.as_str()).cmp(&(&id.run, &id.revision, task))
            })
            .ok()
    };
    for root in 0..n {
        if !status[root].is_empty() {
            continue;
        }
        // Iterative depth-first resolution; a cycle resolves as waiting.
        let mut stack = vec![(root, false)];
        let mut visiting = BTreeSet::new();
        while let Some((i, expanded)) = stack.pop() {
            if !status[i].is_empty() {
                continue;
            }
            let preds: Vec<Option<usize>> = s.invocations[i]
                .predecessors
                .iter()
                .map(|p| lookup(i, p))
                .collect();
            if !expanded {
                visiting.insert(i);
                stack.push((i, true));
                for p in preds.iter().flatten() {
                    if status[*p].is_empty() && !visiting.contains(p) {
                        stack.push((*p, false));
                    }
                }
                continue;
            }
            let of = |p: &Option<usize>| p.map_or("", |p| status[p]);
            status[i] = if preds.iter().any(|p| {
                matches!(
                    of(p),
                    "failed" | "upstream_failed" | "cancelled" | "unknown_effects"
                )
            }) {
                "upstream_failed"
            } else if preds.iter().all(|p| of(p) == "succeeded") {
                "ready"
            } else {
                "waiting"
            };
            visiting.remove(&i);
        }
    }
    Ok(())
}

#[derive(Default)]
struct Asset {
    key: Option<String>,
    calendars: BTreeSet<String>,
    /// Engine partition domains its keyed records are bound to.
    domains: BTreeSet<String>,
    unpartitioned: bool,
    /// (source, output index), materialized and completed-empty.
    outputs: Vec<(usize, usize)>,
    /// Indexes of its check result rows.
    checks: Vec<usize>,
    /// (source, hold index) of holds whose scope names this asset.
    holds: Vec<(usize, usize)>,
    /// (source, structure index): declared roles per plan revision.
    structures: Vec<(usize, usize)>,
}

fn validate_sources(sources: &[CatalogWorkspaceSource]) -> Result<String, Error> {
    let namespace = sources
        .first()
        .ok_or(UNAVAILABLE)?
        .deployment
        .namespace
        .clone();
    if sources.len() > MAX_SOURCES
        || sources.iter().any(|s| s.deployment.namespace != namespace)
        || sources
            .windows(2)
            .any(|w| w[0].deployment.incarnation == w[1].deployment.incarnation)
        // Unnamed (predecessor) edges only come from, and only appear with,
        // the retained-predecessor route.
        || sources.iter().any(|s| {
            s.edges.iter().any(|e| {
                e.input.is_none() != (s.data_bindings == "retained_predecessors")
            })
        })
    {
        return Err(UNAVAILABLE);
    }
    for s in sources {
        let receipt = |id: &flow_model::native_task::InvocationId, commit: &str| {
            s.receipts
                .binary_search_by(|r| r.invocation.cmp(id))
                .ok()
                .map(|n| &s.receipts[n])
                .filter(|r| r.succeeded && r.commit == commit)
        };
        // Edges or outputs whose endpoint is not a selected accepted success
        // are not silently dropped.
        if s.edges.iter().any(|e| {
            receipt(&e.consumer, &e.consumer_commit).is_none()
                || receipt(&e.upstream, &e.upstream_commit).is_none()
        }) || s
            .partitions
            .iter()
            .any(|p| receipt(&p.producer, &p.commit).is_none())
        {
            return Err(UNAVAILABLE);
        }
    }
    Ok(namespace)
}

/// The projector's output for one generation.
struct Projected {
    /// The root with every cursor absolute.
    root: Value,
    root_bytes: Vec<u8>,
    files: Files,
}

/// One exported run: its source, index and first relation pages.
struct RunAt {
    si: usize,
    ri: usize,
    invocations: BodyId,
    /// Page ranges of the invocations relation when it has several pages.
    invocation_pages: Option<BodyId>,
    attempts: BodyId,
}

/// A run's links as cursors.
fn run_links(run: &RunAt) -> Value {
    let mut links = json!({"attempts":cursor(run.attempts),"invocations":cursor(run.invocations)});
    if let Some(pages) = run.invocation_pages {
        links["invocation_pages"] = cursor(pages);
    }
    links
}

/// Which runs a generation exports (`generate.catalog.window`). A run is
/// exported while either rule keeps it: it is among the newest
/// `runs_per_flow` runs of its flow, or it was created within `days` of the
/// newest instant the sources record. A run whose creation is not recorded
/// is always exported.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
pub(crate) struct Window {
    pub runs_per_flow: u32,
    pub days: u32,
}

impl Default for Window {
    fn default() -> Self {
        Self {
            runs_per_flow: 200,
            days: 30,
        }
    }
}

/// Most runs per flow and days one window option may name.
pub(crate) const MAX_WINDOW_RUNS: u32 = 1_000_000;
pub(crate) const MAX_WINDOW_DAYS: u32 = 36_500;

impl Window {
    pub(crate) fn valid(&self) -> bool {
        self.runs_per_flow <= MAX_WINDOW_RUNS
            && self.days <= MAX_WINDOW_DAYS
            && (self.runs_per_flow > 0 || self.days > 0)
    }
}

/// What one workspace export publishes and how many generations it keeps.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct ExportOptions {
    /// Publish each failed attempt's redacted message beside its class.
    pub failure_messages: bool,
    pub window: Window,
    /// After the head moves, keep this many generations (the head and its
    /// newest predecessors); `None` keeps every complete generation.
    pub keep_generations: Option<u32>,
    /// Publish each task's source text (`generate.source-in-exports`);
    /// only an execution-engine export takes it.
    pub source: bool,
}

/// The sources of one generation, in deployment order, with the evidence
/// cut of each and of the whole selection.
pub(super) struct Selection {
    sources: Vec<CatalogWorkspaceSource>,
    namespace: String,
    /// Per source: `sha256:` digest of its serialized evidence.
    cuts: Vec<String>,
    /// The selection digest: namespace and every source's cut.
    digest: String,
}

/// The digest of a source's serialized evidence. Its read time is not
/// evidence and is not serialized.
fn source_cut(s: &CatalogWorkspaceSource) -> Result<String, Error> {
    let mut hasher = identity::BlobHasher::default();
    struct Feed<'h>(&'h mut identity::BlobHasher);
    impl std::io::Write for Feed<'_> {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0
                .update(bytes)
                .map_err(|_| std::io::Error::other("RESOURCE_LIMIT"))?;
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    serde_json::to_writer(Feed(&mut hasher), s).map_err(|_| INVALID)?;
    Ok(hasher.finish().0)
}

/// Order, check and cut the sources of one generation.
///
/// A worker registration that no attempt or receipt names is not exported:
/// it is not evidence of any exported work, and registering a worker (such
/// as the one running this export) must not change the cut. `rflow workers
/// list` shows live registrations.
pub(super) fn select(mut sources: Vec<CatalogWorkspaceSource>) -> Result<Selection, Error> {
    sources.sort_by(|a, b| a.deployment.incarnation.cmp(&b.deployment.incarnation));
    for s in &mut sources {
        let named: BTreeSet<String> = s
            .attempts
            .iter()
            .map(|a| a.worker.clone())
            .chain(s.receipts.iter().map(|r| r.worker.clone()))
            .collect();
        s.workers.retain(|w| named.contains(&w.incarnation));
    }
    let namespace = validate_sources(&sources)?;
    let cuts = sources
        .iter()
        .map(source_cut)
        .collect::<Result<Vec<_>, _>>()?;
    let pinned = sources
        .iter()
        .zip(&cuts)
        .map(|(s, cut)| json!({"deployment":s.deployment.incarnation,"read_cut":cut}))
        .collect::<Vec<_>>();
    let selection =
        serde_json::to_vec(&json!({"selection":SELECTION,"namespace":namespace,"sources":pinned}))
            .map_err(|_| INVALID)?;
    Ok(Selection {
        digest: identity::blob_digest(&selection),
        sources,
        namespace,
        cuts,
    })
}

impl Selection {
    /// The generation ID: a digest of the selection's cut, the read-model
    /// version, the exporter and every option that changes what is
    /// published. An unchanged store exported with the same options has
    /// the same generation; capture and publication times are not in it.
    pub(super) fn generation(&self, options: &ExportOptions) -> Result<String, Error> {
        let mut identity = json!({
            "schema":catalog::READ_SCHEMA,"format":FORMAT_VERSION,
            "exporter":env!("CARGO_PKG_VERSION"),"cut":self.digest,
            "failure_messages":options.failure_messages,"window":options.window});
        if options.source {
            identity["source"] = json!(true);
        }
        let identity = serde_json::to_vec(&identity).map_err(|_| INVALID)?;
        Ok(format!(
            "native-{}",
            &identity::hex(&identity::sha256_bytes(&identity))[..32]
        ))
    }
}

/// Pure projection of selected sources into packed bodies. No store or
/// clock; `published_ms` and `previous` describe the publication.
fn project_into(
    generation: &str,
    selection: Selection,
    mut files: Files,
    published_ms: Option<u64>,
    previous: Option<String>,
    failure_messages: bool,
    window: Window,
) -> Result<Projected, Error> {
    let Selection {
        sources,
        namespace,
        cuts: source_cuts,
        digest,
    } = selection;
    if !window.valid() {
        return Err(Error("INVALID_ARGUMENTS"));
    }
    // The window is anchored at the newest recorded instant, so it is a
    // function of the evidence; with none recorded, at the Unix epoch.
    let anchor_ms = newest_recorded(&sources).unwrap_or(0).max(0);
    let window_from = anchor_ms - i64::from(window.days) * DAY_MS;
    // With no days rule only the count rule keeps a run.
    let days_from = if window.days == 0 {
        i64::MAX
    } else {
        window_from
    };
    let lifecycle = sources.iter().all(|s| s.lifecycle);
    let srcs = sources
        .iter()
        .map(|s| {
            Src::new(s, Some((days_from, window.runs_per_flow))).map(|mut src| {
                src.failure_messages = failure_messages;
                src
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    let mut index = BTreeMap::<&str, Vec<IndexRow>>::new();
    let mut add_index = |collection: &'static str, reference: &Value, body: BodyId| {
        let kind = match collection {
            "deployments" => "deployment",
            "runs" => "run",
            "tasks" => "task",
            "workers" => "worker",
            "assets" => "asset",
            "recovery_holds" => "recovery_hold",
            _ => "automation",
        };
        index.entry(collection).or_default().push(IndexRow {
            key: index_key(reference),
            kind,
            body,
        });
    };
    // Every exported run, newest recorded creation first, then by
    // deployment and ID: the runs collection order and the pack order.
    let mut order: Vec<(usize, usize)> = srcs
        .iter()
        .enumerate()
        .flat_map(|(si, src)| {
            src.runs
                .iter()
                .enumerate()
                .filter(|(_, run)| run.in_window)
                .map(move |(ri, _)| (si, ri))
        })
        .collect();
    order.sort_by(|a, b| {
        let (ra, rb) = (&srcs[a.0].runs[a.1], &srcs[b.0].runs[b.1]);
        rb.created
            .cmp(&ra.created)
            .then_with(|| (srcs[a.0].inc, ra.name).cmp(&(srcs[b.0].inc, rb.name)))
    });
    // Attempts in the window, newest recorded readiness first: the order of
    // task, worker and open-work listings.
    // Pre-sized: growing vectors of a million rows would leave their
    // abandoned buffers behind as heap holes for the rest of the export.
    let mut attempt_order = Vec::with_capacity(srcs.iter().map(|s| s.s.attempts.len()).sum());
    for &(si, ri) in &order {
        let src = &srcs[si];
        for n in src.runs[ri].invocations.clone() {
            for k in src.attempts[n].clone() {
                let l = &src.s.attempts[k].lifecycle;
                attempt_order.push((l.ready_at_ms.or(l.claimed_at_ms), si, k));
            }
        }
    }
    attempt_order.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| (a.1, a.2).cmp(&(b.1, b.2))));
    // Runs: each run's invocation relations, its invocations and attempts
    // pages and its resource are written together, so one run reads from
    // one pack.
    let mut runs = Vec::with_capacity(order.len());
    for &(si, ri) in &order {
        let src = &srcs[si];
        let s = src.s;
        let inc = src.inc;
        let run = &src.runs[ri];
        let mut members = Vec::with_capacity(run.invocations.len());
        for n in run.invocations.clone() {
            let iref = invocation_ref(inc, &s.invocations[n].id);
            let tries = src.attempts[n].clone();
            // An empty relation is not a body: the invocation's `counts`
            // record zero and its `links` omit it (known none, not unknown).
            let mut link = serde_json::Map::new();
            if !tries.is_empty() {
                let first = files.chain(
                    "page",
                    &[("subject", iref.clone()), ("relation", json!("attempts"))],
                    tries.len(),
                    RELATION_ROWS,
                    |i| src.attempt_json(tries.start + i),
                )?;
                link.insert("attempts".into(), cursor(first));
            }
            // Supplied DATA edges in both directions: what this receipt
            // read and which receipts read it (its impact).
            for (relation, by) in [("inputs", &src.inputs), ("consumers", &src.consumers)] {
                let edges = by
                    .get(&n)
                    .map(|ks| {
                        ks.iter()
                            .map(|k| lineage_edge(inc, &s.edges[*k]))
                            .collect::<Result<Vec<_>, _>>()
                    })
                    .transpose()?
                    .unwrap_or_default();
                if !edges.is_empty() {
                    let first = files.relation(&iref, relation, &edges)?;
                    link.insert(relation.into(), cursor(first));
                }
            }
            let produced = src
                .outputs
                .get(&n)
                .map(|ks| {
                    ks.iter()
                        .filter(|k| s.partitions[**k].kind == WorkspaceOutputKind::Materialized)
                        .map(|k| output_json(src, *k))
                        .collect::<Result<Vec<_>, _>>()
                })
                .transpose()?
                .unwrap_or_default();
            if !produced.is_empty() {
                let first = files.relation(&iref, "materializations", &produced)?;
                link.insert("materializations".into(), cursor(first));
            }
            members.push(invocation_json(src, n, Some(&Value::Object(link)))?);
        }
        let rref = run_ref(inc, run.name);
        // Members as full invocation resources, so a run page needs no
        // point read per invocation. They are in (revision, task) order; a
        // run of more than one page adds the page ranges, so one invocation
        // of a 100,000-task run is one index read and one page.
        let pages = files.chain_pages(
            "page",
            &[
                ("subject", rref.clone()),
                ("relation", json!("invocations")),
            ],
            members.len(),
            RELATION_ROWS,
            |i| Ok(members[i].clone()),
        )?;
        let invocations = pages.first().map(|(_, id)| *id).ok_or(INVALID)?;
        let key = |i: usize| json!({"revision":members[i]["revision"],"task":members[i]["task"]});
        let invocation_pages = if pages.len() > 1 {
            let ranges: Vec<Value> = pages
                .iter()
                .map(|(range, id)| {
                    json!({"first":key(range.start),"last":key(range.end - 1),"ref":cursor(*id)})
                })
                .collect();
            Some(files.derived(
                "invocation_pages",
                json!(["runs"]),
                Value::Array(ranges),
                &[("subject", rref.clone())],
            )?)
        } else {
            None
        };
        drop(members);
        let tries: Vec<usize> = run
            .invocations
            .clone()
            .flat_map(|i| src.attempts[i].clone())
            .collect();
        let attempts = files.chain(
            "page",
            &[("subject", rref.clone()), ("relation", json!("attempts"))],
            tries.len(),
            RELATION_ROWS,
            |i| src.attempt_json(tries[i]),
        )?;
        let at = RunAt {
            si,
            ri,
            invocations,
            invocation_pages,
            attempts,
        };
        let body = files.resource(&run_json(src, ri, Some(&run_links(&at)))?)?;
        add_index("runs", &rref, body);
        runs.push(at);
    }
    // A run outside the window is indexed as such, with its status and
    // counts and no relations, so a reader never reports it as missing.
    for src in &srcs {
        for (ri, run) in src.runs.iter().enumerate() {
            if run.in_window {
                continue;
            }
            let mut data = run_json(src, ri, None)?;
            data["coverage"] = json!("outside_window");
            let body = files.resource(&data)?;
            add_index("runs", &run_ref(src.inc, run.name), body);
        }
    }
    files.boundary()?;
    let mut listed = serde_json::Map::new();
    let first = files.chain(
        "page",
        &[("collection", json!("runs"))],
        runs.len(),
        PAGE_ROWS,
        |i| {
            let run = &runs[i];
            run_json(&srcs[run.si], run.ri, Some(&run_links(run)))
        },
    )?;
    listed.insert(
        "runs".into(),
        json!({"first":cursor(first),"total":runs.len()}),
    );
    files.boundary()?;
    // Task and worker attempts, newest first.
    let mut task_attempts = BTreeMap::<(usize, &str), Vec<usize>>::new();
    let mut worker_attempts = BTreeMap::<(usize, &str), Vec<usize>>::new();
    for &(_, si, k) in &attempt_order {
        let s = srcs[si].s;
        let a = &s.attempts[k];
        task_attempts
            .entry((si, s.invocations[a.invocation].id.task.as_str()))
            .or_default()
            .push(k);
        worker_attempts
            .entry((si, a.worker.as_str()))
            .or_default()
            .push(k);
    }
    let mut cuts = Vec::new();
    let mut assets = BTreeMap::<String, Asset>::new();
    let mut rows = BTreeMap::<&str, Vec<Value>>::new();
    // Outputs and checks by (source, index), sorted by ID when listed.
    let mut materialization_rows = Vec::new();
    let mut coverage_rows = Vec::new();
    let mut check_rows = Vec::new();
    // Lineage edges by ID digest; produced edges are appended below. The
    // 32-byte digest sorts as the `lineage_edge:sha256:` ID does.
    let mut lineage: Vec<LineageRow> =
        Vec::with_capacity(srcs.iter().map(|s| s.s.edges.len()).sum());
    let mut task_rows = Vec::new();
    for (si, src) in srcs.iter().enumerate() {
        let s = src.s;
        let inc = src.inc;
        // The cut identifies native evidence, not when it was read.
        let cut = &source_cuts[si];
        // Asset identity and labels.
        for (k, p) in s.partitions.iter().enumerate() {
            let id = p.asset.clone().unwrap_or_else(|| p.binding.clone());
            let asset = assets.entry(id).or_default();
            asset.key = p.asset.clone();
            match (&p.partition, &p.calendar_contract) {
                (Some(_), Some(calendar)) => {
                    asset.calendars.insert(calendar.clone());
                }
                // An engine record of a slice: the asset's bound domain.
                (Some(_), None) => {
                    let domain = p
                        .asset
                        .as_ref()
                        .and_then(|key| s.facts.asset_domains.get(key))
                        .ok_or(UNAVAILABLE)?;
                    asset.domains.insert(domain.clone());
                }
                (None, None) => asset.unpartitioned = true,
                _ => return Err(UNAVAILABLE),
            }
            // A bound asset is partitioned by its domain, even while its
            // records are whole (a body that does not name its slices).
            if let Some(domain) = p
                .asset
                .as_ref()
                .and_then(|key| s.facts.asset_domains.get(key))
            {
                asset.domains.insert(domain.clone());
            }
            asset.outputs.push((si, k));
        }
        // A bound asset is deployment state: it is listed with its domain
        // before any record (every key missing).
        for (key, domain) in &s.facts.asset_domains {
            let asset = assets.entry(key.clone()).or_default();
            asset.key = Some(key.clone());
            asset.domains.insert(domain.clone());
        }
        // Declared roles name an asset by key even before it has outputs.
        for (k, declared) in s.structures.iter().enumerate() {
            let asset = assets.entry(declared.asset.clone()).or_default();
            asset.key = Some(declared.asset.clone());
            asset.structures.push((si, k));
        }
        for (k, hold) in s.holds.iter().enumerate() {
            for (kind, name, _) in &hold.writes {
                // A hold names the asset as its write scope does (often the
                // native asset_key ID); it decorates an exported asset of
                // that ID and never creates one.
                if kind == "asset"
                    && let Some(asset) = assets.get_mut(name)
                    && asset.holds.last() != Some(&(si, k))
                {
                    asset.holds.push((si, k));
                }
            }
        }
        // Lineage edges between invocations.
        for (k, e) in s.edges.iter().enumerate() {
            let row = lineage_edge(inc, e)?;
            lineage.push((id_digest(&row["id"])?, Some((si, k)), 0));
        }
        // Tasks: one per (deployment, task name), over every retained invocation.
        let mut by_task = BTreeMap::<&str, Vec<usize>>::new();
        for (n, inv) in s.invocations.iter().enumerate() {
            by_task.entry(inv.id.task.as_str()).or_default().push(n);
        }
        for (task, members) in &by_task {
            let tref = task_ref(inc, task);
            let tries = task_attempts.remove(&(si, *task)).unwrap_or_default();
            let attempts_first = files.chain(
                "page",
                &[("subject", tref.clone()), ("relation", json!("attempts"))],
                tries.len(),
                RELATION_ROWS,
                |i| src.attempt_json(tries[i]),
            )?;
            let definitions: BTreeSet<&str> = members
                .iter()
                .map(|n| s.invocations[*n].definition.as_str())
                .collect();
            let retry: BTreeSet<i64> = members
                .iter()
                .filter_map(|n| s.invocations[*n].retry_max)
                .collect();
            let outputs: BTreeSet<String> = members
                .iter()
                .flat_map(|n| src.outputs.get(n).into_iter().flatten())
                .map(|k| {
                    let p = &s.partitions[*k];
                    p.asset.clone().unwrap_or_else(|| p.binding.clone())
                })
                .collect();
            let mut data = json!({"type":"task","id":task,"deployment":deployment_ref(inc),
                "group":null,"owners":null,"code":null,
                "definitions":definitions,
                "retry_policy":if retry.len() == 1 {json!({"max_retries":retry.first()})} else {Value::Null},
                "recovery":null,"inputs":null,"outputs":null,
                "placement_selector":null,
                // Which assets: the lineage adjacency's task-to-asset edges.
                "counts":{"invocations":members.len(),"attempts":tries.len(),
                    "produced_assets":outputs.len()},
                "links":{"attempts":cursor(attempts_first)}});
            declared_task(&mut data, s, inc, task, members);
            let body = files.resource(&data)?;
            add_index("tasks", &tref, body);
            task_rows.push(data);
        }
        // Workers. The last activity reads every retained attempt.
        let mut last_seen = BTreeMap::<&str, i64>::new();
        for a in &s.attempts {
            let l = &a.lifecycle;
            if let Some(t) = l.last_renewed_at_ms.max(l.claimed_at_ms).max(l.ended_at_ms) {
                let entry = last_seen.entry(a.worker.as_str()).or_insert(t);
                *entry = (*entry).max(t);
            }
        }
        for w in &s.workers {
            let wref = worker_ref(inc, &w.incarnation);
            let tries = worker_attempts
                .remove(&(si, w.incarnation.as_str()))
                .unwrap_or_default();
            let attempts_first = files.chain(
                "page",
                &[("subject", wref.clone()), ("relation", json!("attempts"))],
                tries.len(),
                RELATION_ROWS,
                |i| src.attempt_json(tries[i]),
            )?;
            let data = json!({"type":"worker","id":w.incarnation,"deployment":deployment_ref(inc),
                "logical_id":w.logical_id,"pools":null,"task_groups":null,"labels":null,
                "runtime":null,"admission":null,"registered_at":at(w.registered_at_ms)?,
                "last_heartbeat_at":at(last_seen.get(w.incarnation.as_str()).copied())?,
                "host":if w.host.is_some() {json!({"name":w.host,"cpus":null,"memory_bytes":null})} else {Value::Null},
                "capacity":if w.slots.is_some() {json!({"slots":w.slots})} else {Value::Null},
                "slot":w.slot,
                "links":{"attempts":cursor(attempts_first)}});
            let body = files.resource(&data)?;
            add_index("workers", &wref, body);
            rows.entry("workers").or_default().push(data);
        }
        // Attempts by a worker the registry does not list are refused.
        if worker_attempts.keys().any(|(s, _)| *s == si) {
            return Err(UNAVAILABLE);
        }
        // Outputs and checks.
        for (k, p) in s.partitions.iter().enumerate() {
            match p.kind {
                WorkspaceOutputKind::Materialized => {
                    materialization_rows.push((p.materialization.as_str(), si, k));
                }
                WorkspaceOutputKind::CompletedEmpty => {
                    coverage_rows.push((p.materialization.as_str(), si, k));
                }
            }
        }
        let materialized: BTreeMap<&str, usize> = s
            .partitions
            .iter()
            .enumerate()
            .filter(|(_, p)| p.kind == WorkspaceOutputKind::Materialized)
            .map(|(k, p)| (p.materialization.as_str(), k))
            .collect();
        for c in &s.checks {
            let Some(&m) = materialized.get(c.materialization.as_str()) else {
                continue;
            };
            let p = &s.partitions[m];
            let asset = p.asset.clone().unwrap_or_else(|| p.binding.clone());
            let evaluator = src.invocation(&c.evaluator).ok_or(UNAVAILABLE)?;
            let row = json!({"type":"check_result",
                "id":digest_id("check_result", &json!([inc, c.commit, c.contract, c.materialization]))?,
                "asset":asset_ref(&asset),"check":c.name.as_deref().unwrap_or(&c.contract),
                "partition_key":p.partition,
                "materialization":{"type":"materialization","id":c.materialization},
                "outcome":match c.verdict {"pass" => "passed", "fail" => "failed", _ => "unavailable"},
                "verdict":c.verdict,"severity":c.severity,
                "evaluated_at":at(src.accepted_at(evaluator))?,
                "evaluator":invocation_ref(inc, &c.evaluator),"commit":c.commit,
                "value":null,"detail":null});
            assets
                .entry(asset)
                .or_default()
                .checks
                .push(check_rows.len());
            check_rows.push(row);
        }
        // Recovery holds.
        for hold in &s.holds {
            let id = hold.generation.to_string();
            let href = json!({"type":"recovery_hold","id":id,"deployment":inc});
            let scope = |(kind, name, slice): &(String, String, String)| {
                if kind == "asset" && !assets.contains_key(name) {
                    // Not an exported asset ID: keep the native scope name.
                    json!({"asset_key":name,
                        "partition_key":if slice.is_empty() {Value::Null} else {json!(slice)},
                        "resource":null})
                } else if kind == "asset" {
                    json!({"asset":asset_ref(name),
                        "partition_key":if slice.is_empty() {Value::Null} else {json!(slice)},
                        "resource":null})
                } else {
                    json!({"resource":name,"partition_key":null})
                }
            };
            let scopes: Vec<Value> = hold.writes.iter().map(scope).collect();
            let opened = src
                .invocation(&hold.invocation)
                .and_then(|n| {
                    src.attempts[n]
                        .clone()
                        .find(|k| s.attempts[*k].id == hold.attempt)
                })
                .and_then(|k| s.attempts[k].lifecycle.ended_at_ms);
            let history: Vec<Value> = hold
                .release
                .iter()
                .map(|r| {
                    json!({"resolution":if r.assessed {"release_stopped_and_assessed"} else {"release_without_repeat"},
                        "actor":r.actor,"reason":r.reason,"authority":r.authority,
                        "generation":r.generation})
                })
                .collect();
            let data = json!({"type":"recovery_hold","id":id,"deployment":deployment_ref(inc),
                "state":if hold.release.is_some() {"resolved"} else {"open"},
                "scope":scopes.first().cloned().unwrap_or_else(|| json!({})),
                "scopes":scopes,
                "task":task_ref(inc, &hold.invocation.task),
                "run":run_ref(inc, &hold.invocation.run),
                "invocation":invocation_ref(inc, &hold.invocation),
                "attempt":attempt_ref(inc, &hold.attempt),
                "opened_at":at(opened)?,"reason":hold.reason,"summary":null,
                "pending_inputs":null,"resolutions":null,"history":history});
            let body = files.resource(&data)?;
            add_index("recovery_holds", &href, body);
            rows.entry("recovery_holds").or_default().push(data);
        }
        // Automations (triggers whose kind the store records).
        for trigger in &s.triggers {
            let Some(kind) = trigger.kind else { continue };
            let aref = json!({"type":"automation","id":trigger.key,"deployment":inc});
            let evaluations: Vec<Value> = trigger
                .evaluations
                .iter()
                .rev()
                .map(|e| {
                    let runs: Vec<Value> = e
                        .requests
                        .iter()
                        .filter_map(|(_, run)| run.as_deref().map(|r| run_ref(inc, r)))
                        .collect();
                    json!({"type":"automation_evaluation","id":e.id,"deployment":deployment_ref(inc),
                        "automation":aref,"revision":e.revision,"evaluated_at":null,
                        "result":if e.requests.is_empty() {"skipped"} else {"requested"},
                        "skip_reason":null,"requests":runs,
                        "pending_requests":e.requests.iter().filter(|(_, r)| r.is_none()).count()})
                })
                .collect();
            let evaluations_first = files.relation(&aref, "evaluations", &evaluations)?;
            let data = json!({"type":"automation","id":trigger.key,"deployment":deployment_ref(inc),
                "kind":kind,
                "target":trigger.target_task.as_deref().map(|t| task_ref(inc, t)),
                "spec":null,"enabled":null,"last_evaluated_at":null,"next_due_at":null,
                "description":null,"links":{"evaluations":cursor(evaluations_first)}});
            let body = files.resource(&data)?;
            add_index("automations", &aref, body);
            rows.entry("automations").or_default().push(data);
            rows.entry("automation_evaluations")
                .or_default()
                .extend(evaluations);
        }
        // Engine automations: definition, state, next
        // due, the newest evaluations with their explanations, the newest
        // requests linked to their runs, and the request counts (a
        // backfill's coverage).
        for auto in &s.facts.automations {
            automation_rows(&mut files, &mut add_index, &mut rows, inc, auto)?;
        }
        // Ordered streams: start, marks, standing, and the units relation.
        for stream in &s.facts.streams {
            stream_rows(&mut files, &mut rows, inc, stream)?;
        }
        // Sources with their polls, consumers with their applications and
        // imported lineage with its occurrences and claims.
        capture::rows(&mut files, &mut rows, inc, &s.facts.capture)?;
        // Deployment.
        let dref = deployment_ref(inc);
        let run_refs: Vec<Value> = runs
            .iter()
            .filter(|r| r.si == si)
            .map(|r| run_ref(inc, src.runs[r.ri].name))
            .collect();
        let runs_first = files.relation(&dref, "runs", &run_refs)?;
        let data = json!({"type":"deployment","id":inc,"namespace":namespace,
            "backend":s.backend,"active":true,"links":{"runs":cursor(runs_first)}});
        let body = files.resource(&data)?;
        add_index("deployments", &dref, body);
        rows.entry("deployments").or_default().push(data);
        cuts.push(json!({"deployment":dref,"backend":s.backend,"read_cut":cut,
            "captured_at":instant(s.captured_at_ms)?,"input_route":src.route,
            "counts":{"runs":src.runs.len(),
                "runs_in_window":src.runs.iter().filter(|r| r.in_window).count(),
                "invocations":s.invocations.len(),"attempts":s.attempts.len(),
                "workers":s.workers.len(),"materializations":s.partitions.iter()
                    .filter(|p| p.kind == WorkspaceOutputKind::Materialized).count(),
                "holds":s.holds.len()},
            "watermarks":null}));
    }
    files.boundary()?;
    // Assets: each asset's relations, summary and resource share a pack.
    let mut asset_rows = Vec::new();
    let mut summaries = Vec::new();
    for (id, asset) in &assets {
        // One partitioning per asset key across every source, or refuse.
        let partitioning = match (
            &asset.key,
            asset.calendars.len(),
            asset.domains.len(),
            asset.unpartitioned,
        ) {
            (None, ..) => Value::Null,
            // Known only from declared roles: nothing says how it is
            // partitioned. A bound asset's domain does, records or not.
            _ if asset.outputs.is_empty() && asset.domains.is_empty() => Value::Null,
            (Some(_), 0, 0, _) => json!({"dimensions":[]}),
            // The bound domain, at the revision the (first holding) source
            // was read at.
            (Some(_), 0, 1, _) => {
                let name = asset.domains.first().ok_or(UNAVAILABLE)?;
                let domain = srcs
                    .iter()
                    .find_map(|src| src.s.facts.domain(name))
                    .ok_or(UNAVAILABLE)?;
                json!({"dimensions":[{"name":domain.name,"kind":domain.kind,
                    "calendar_contract":null,"timezone":domain.timezone,"values":domain.keys,
                    "revision":domain.revision,"state":domain.state}]})
            }
            (Some(_), 1, 0, false) => json!({"dimensions":[{"name":"civil_day","kind":"civil_day",
                "calendar_contract":asset.calendars.first()}]}),
            _ => return Err(UNAVAILABLE),
        };
        let aref = asset_ref(id);
        let mut materializations = Vec::new();
        let mut coverage = Vec::new();
        let mut latest: BTreeMap<String, (Option<i64>, Value)> = BTreeMap::new();
        // Observed schemas: one observation per digest, its newest
        // materialization (the store records them; nothing is inferred).
        let observes = asset
            .outputs
            .iter()
            .any(|(si, _)| srcs[*si].s.facts.values_recorded);
        let mut observed: BTreeMap<String, (Option<i64>, Value)> = BTreeMap::new();
        for (si, k) in &asset.outputs {
            let src = &srcs[*si];
            let p = &src.s.partitions[*k];
            let row = output_json(src, *k)?;
            let producer = src.invocation(&p.producer).ok_or(UNAVAILABLE)?;
            let accepted = src.accepted_at(producer);
            if let Some(schema) = observed_of(src, p)
                && p.kind == WorkspaceOutputKind::Materialized
            {
                let newer = observed.get(&schema.digest).is_none_or(|(when, row)| {
                    accepted > *when
                        || (accepted == *when
                            && row["materialization"]["commit"].as_str() < Some(&p.commit))
                });
                if newer {
                    let mut entry = schema_json(schema);
                    entry["type"] = json!("schema_observation");
                    entry["id"] = json!(digest_id(
                        "schema_observation",
                        &json!([id, schema.digest])
                    )?);
                    entry["asset"] = aref.clone();
                    entry["observed_at"] = at(accepted)?;
                    entry["provenance"] = json!("observed");
                    entry["materialization"] =
                        json!({"type":"materialization","id":p.materialization,"commit":p.commit});
                    observed.insert(schema.digest.clone(), (accepted, entry));
                }
            }
            if let Some(key) = &p.partition {
                // The most recently accepted output per key; ties keep the
                // later commit order of the source.
                let replace = latest
                    .get(key)
                    .is_none_or(|(when, _)| accepted.is_some() && accepted >= *when);
                if replace {
                    let state = match p.kind {
                        WorkspaceOutputKind::Materialized => "materialized",
                        WorkspaceOutputKind::CompletedEmpty => "completed_empty",
                    };
                    latest.insert(
                        key.clone(),
                        (
                            accepted,
                            json!({"type":"partition","asset":aref,"key":key,"state":state,
                            "latest":{"type":if p.kind == WorkspaceOutputKind::Materialized {"materialization"} else {"coverage"},
                                "id":p.materialization},
                            "attempt":src.accepted_attempt(producer).map(|a| attempt_ref(src.inc, a)),
                            "accepted_at":at(accepted)?,"consumption":null}),
                        ),
                    );
                }
            }
            match p.kind {
                WorkspaceOutputKind::Materialized => materializations.push((accepted, row)),
                WorkspaceOutputKind::CompletedEmpty => coverage.push((accepted, row)),
            }
        }
        // Newest first where acceptance is recorded, then by the later
        // commit (as the store orders an asset's materializations), then ID.
        let newest = |rows: &mut Vec<(Option<i64>, Value)>| {
            rows.sort_by(|a, b| {
                b.0.cmp(&a.0)
                    .then_with(|| b.1["commit"].as_str().cmp(&a.1["commit"].as_str()))
                    .then_with(|| a.1["id"].as_str().cmp(&b.1["id"].as_str()))
            });
            rows.drain(..).map(|(_, v)| v).collect::<Vec<_>>()
        };
        let materializations = newest(&mut materializations);
        let coverage = newest(&mut coverage);
        let mut schema_history: Vec<(Option<i64>, Value)> = observed.into_values().collect();
        schema_history.sort_by(|a, b| {
            b.0.cmp(&a.0)
                .then_with(|| {
                    b.1["materialization"]["commit"]
                        .as_str()
                        .cmp(&a.1["materialization"]["commit"].as_str())
                })
                .then_with(|| a.1["id"].as_str().cmp(&b.1["id"].as_str()))
        });
        let schema_history: Vec<Value> = schema_history
            .into_iter()
            .map(|(_, mut v)| {
                // The commit only orders; the reference is the materialization.
                if let Some(m) = v["materialization"].as_object_mut() {
                    m.remove("commit");
                }
                v
            })
            .collect();
        let mut partitions: Vec<Value> = latest.into_values().map(|(_, v)| v).collect();
        partitions.reverse();
        let mut checks: Vec<Value> = asset
            .checks
            .iter()
            .map(|c| check_rows[*c].clone())
            .collect();
        checks.sort_by(|a, b| a["id"].as_str().cmp(&b["id"].as_str()));
        let producer = materializations
            .first()
            .and_then(|m| m["producer"].as_object())
            .map(|p| {
                task_ref(
                    p["deployment"].as_str().unwrap_or(""),
                    p["task"].as_str().unwrap_or(""),
                )
            });
        let mut links = json!({
            "materializations":cursor(files.relation(&aref, "materializations", &materializations)?),
            "coverage_records":cursor(files.relation(&aref, "coverage_records", &coverage)?),
            "partitions":cursor(files.relation(&aref, "partitions", &partitions)?),
            "check_results":cursor(files.relation(&aref, "check_results", &checks)?),
        });
        if observes {
            links["schema_history"] =
                cursor(files.relation(&aref, "schema_history", &schema_history)?);
        }
        let contracts: BTreeSet<&str> = checks.iter().filter_map(|c| c["check"].as_str()).collect();
        let mut data = json!({"type":"asset","id":id,"key":asset.key,
            "kind":if asset.key.is_some() {json!("asset")} else {Value::Null},
            "group":null,"owners":null,"tags":null,"description":null,
            "partitioning":partitioning,"producer":producer,"consumers":null,
            "checks":contracts,
            "latest_materialization":materializations.first()
                .map(|m| json!({"type":"materialization","id":m["id"]})),
            "lineage_source":"accepted_receipts","code":null,"links":links});
        // Declared roles, one entry per deployment and plan revision; roles
        // may differ between revisions and each is shown with its own.
        if !asset.structures.is_empty() {
            let declared: Vec<Value> = asset
                .structures
                .iter()
                .map(|(si, k)| {
                    let src = &srcs[*si];
                    let st = &src.s.structures[*k];
                    json!({"deployment":deployment_ref(src.inc),"revision":st.revision,
                        "roles":st.roles,
                        "bound":st.bound.iter().map(|b| json!({"task":task_ref(src.inc, &b.task),
                            "parameter":b.parameter,"uses":b.uses,"uses_origin":b.uses_origin}))
                            .collect::<Vec<_>>()})
                })
                .collect();
            data["structure"] = Value::Array(declared);
            described_asset(&mut data, &srcs, &asset.structures);
        }
        let facts = derived::AssetFacts {
            data: data.clone(),
            partitions,
            checks,
            holds: asset
                .holds
                .iter()
                .map(|(si, k)| {
                    let hold = &srcs[*si].s.holds[*k];
                    (
                        hold.release.is_none(),
                        json!({"type":"recovery_hold","id":hold.generation.to_string(),
                            "deployment":srcs[*si].inc}),
                    )
                })
                .collect(),
            materializations: materializations.len(),
        };
        let status = derived::asset_status(&facts);
        let mut relations = vec![
            ("materializations", &materializations),
            ("coverage_records", &coverage),
            ("partitions", &facts.partitions),
            ("check_results", &facts.checks),
        ];
        if observes {
            relations.push(("schema_history", &schema_history));
        }
        data["summary"] = cursor(derived::asset_summary(
            &mut files,
            &aref,
            &relations,
            status.clone(),
        )?);
        let body = files.resource(&data)?;
        add_index("assets", &aref, body);
        // Only the resource and its status outlive this asset.
        summaries.push(derived::AssetRow {
            data: data.clone(),
            status,
        });
        asset_rows.push(data);
    }
    files.boundary()?;
    // Execution lineage: each task that produced an asset, per deployment.
    let mut produced = BTreeMap::<(String, String, String), Value>::new();
    for src in &srcs {
        for p in &src.s.partitions {
            if p.kind != WorkspaceOutputKind::Materialized {
                continue;
            }
            let asset = p.asset.clone().unwrap_or_else(|| p.binding.clone());
            produced
                .entry((src.inc.to_owned(), p.producer.task.clone(), asset.clone()))
                .or_insert_with(|| {
                    json!({"type":"lineage_edge",
                        "deployment":deployment_ref(src.inc),
                        "from":task_ref(src.inc, &p.producer.task),"to":asset_ref(&asset),
                        "layer":"execution",
                        "evidence":{"kind":"materialization",
                            "materialization":{"type":"materialization","id":p.materialization}},
                        "confidence":"verified"})
                });
        }
    }
    let mut produced_rows = Vec::new();
    for ((inc, task, asset), mut edge) in produced {
        edge["id"] = json!(digest_id("lineage_edge", &json!([inc, task, asset]))?);
        produced_rows.push(edge);
    }
    // Canonical collections.
    // Each collection starts its own pack: a reader of one listing never
    // pays for the tail of another.
    let mut put = |files: &mut Files, name: &str, rows: &[Value]| -> Result<(), Error> {
        files.boundary()?;
        let first = files.page_rows(&[("collection", json!(name))], rows, PAGE_ROWS)?;
        listed.insert(
            name.into(),
            json!({"first":cursor(first),"total":rows.len()}),
        );
        Ok(())
    };
    put(
        &mut files,
        "deployments",
        &rows.remove("deployments").unwrap_or_default(),
    )?;
    put(&mut files, "tasks", &task_rows)?;
    put(
        &mut files,
        "workers",
        &rows.remove("workers").unwrap_or_default(),
    )?;
    put(&mut files, "assets", &asset_rows)?;
    let mut sealed = |files: &mut Files,
                      name: &str,
                      count: usize,
                      row: &mut dyn FnMut(usize) -> Result<Value, Error>|
     -> Result<(), Error> {
        files.boundary()?;
        let first = files.chain(
            "page",
            &[("collection", json!(name))],
            count,
            PAGE_ROWS,
            row,
        )?;
        listed.insert(name.into(), json!({"first":cursor(first),"total":count}));
        Ok(())
    };
    materialization_rows.sort_unstable();
    sealed(
        &mut files,
        "materializations",
        materialization_rows.len(),
        &mut |i| {
            let (_, si, k) = materialization_rows[i];
            output_json(&srcs[si], k)
        },
    )?;
    coverage_rows.sort_unstable();
    sealed(
        &mut files,
        "coverage_records",
        coverage_rows.len(),
        &mut |i| {
            let (_, si, k) = coverage_rows[i];
            output_json(&srcs[si], k)
        },
    )?;
    check_rows.sort_by(|a, b| a["id"].as_str().cmp(&b["id"].as_str()));
    sealed(&mut files, "check_results", check_rows.len(), &mut |i| {
        Ok(check_rows[i].clone())
    })?;
    for name in [
        "recovery_holds",
        "automations",
        "automation_evaluations",
        "streams",
        "sources",
        "consumers",
        "lineage_imports",
    ] {
        let rows = rows.remove(name).unwrap_or_default();
        sealed(&mut files, name, rows.len(), &mut |i| Ok(rows[i].clone()))?;
    }
    // Lineage edges by ID: invocation edges regenerated from the source.
    for (i, e) in produced_rows.iter().enumerate() {
        lineage.push((id_digest(&e["id"])?, None, i));
    }
    lineage.sort_unstable();
    let lineage_row = |i: usize| -> Result<Value, Error> {
        match &lineage[i] {
            (_, Some((si, k)), _) => lineage_edge(srcs[*si].inc, &srcs[*si].s.edges[*k]),
            (_, None, p) => Ok(produced_rows[*p].clone()),
        }
    };
    sealed(&mut files, "lineage_edges", lineage.len(), &mut |i| {
        lineage_row(i)
    })?;
    files.boundary()?;
    // Derived bodies.
    let mut id_index = serde_json::Map::new();
    for (name, rows) in index {
        id_index.insert(name.into(), json!(files.id_index(name, rows)?));
    }
    let open_work: Vec<(usize, usize)> = attempt_order
        .iter()
        .filter(|(_, si, k)| {
            matches!(
                srcs[*si].attempt_status[*k],
                "running" | "blocked" | "deferred"
            )
        })
        .map(|(_, si, k)| (*si, *k))
        .collect();
    let run_order: Vec<(usize, usize)> = runs.iter().map(|r| (r.si, r.ri)).collect();
    let derived = derived::project(
        &mut files,
        &mut derived::Inputs {
            srcs: &srcs,
            assets: &summaries,
            tasks: &task_rows,
            runs: &run_order,
            lineage: &mut (0..lineage.len()).map(lineage_row),
            open_work: &open_work,
            attempt_order: &attempt_order,
        },
        id_index,
    )?;
    let captured_at = sources
        .iter()
        .map(|s| s.captured_at_ms)
        .min()
        .ok_or(UNAVAILABLE)?;
    let recorded = |yes: bool| if yes { "complete" } else { "not_recorded" };
    let automations_known = sources
        .iter()
        .all(|s| s.triggers.iter().all(|t| t.kind.is_some()));
    // Engine sources record what workers observed; other sources none.
    let schemas = match sources.iter().filter(|s| s.facts.values_recorded).count() {
        0 => "not_exported",
        n if n == sources.len() => "observed_only",
        _ => "partial",
    };
    // Engine sources record ordered streams and gate decisions, and capture
    // (sources, polls, consumers, applications, imported lineage); other
    // sources none.
    let streams = match sources.iter().filter(|s| s.facts.values_recorded).count() {
        0 => "not_recorded",
        n if n == sources.len() => "complete",
        _ => "partial",
    };
    let root = json!({"schema":catalog::READ_SCHEMA,"generation":generation,"kind":"resource",
        "data":{"type":"export","id":generation,
            "format":{"name":"rustflow.read","version":FORMAT_VERSION},
            "namespace":namespace,"captured_at":instant(captured_at)?,
            "published_at":published_ms.map(instant).transpose()?,
            "previous_generation":previous,
            "window":{"from":instant(u64::try_from(window_from.max(0)).map_err(|_| INVALID)?)?,
                "to":instant(u64::try_from(anchor_ms).map_err(|_| INVALID)?)?,
                "anchor":"newest_recorded","runs_per_flow":window.runs_per_flow,"days":window.days,
                "runs":srcs.iter().map(|s| s.runs.len()).sum::<usize>(),
                "runs_in_window":runs.len(),"outside_window":"indexed"},
            "cut":{"kind":"selected_native_sha256","digest":digest,"sources":cuts},
            "coverage":{"accepted_receipts":"complete","unaccepted_work":"complete",
                "runs":"complete_within_window","attempts":"complete_within_window",
                "recovery_holds":"complete","checks":"accepted_receipts_only",
                "schemas":schemas,"archives":"not_evaluated","observations":"not_exported",
                "backfills":"not_exported",
                "automation":if automations_known {"complete"} else {"partial"},
                "streams":streams,"capture":streams,
                "lifecycle_instants":recorded(lifecycle),"worker_identity":recorded(lifecycle),
                "placement":"not_exported","logs":"not_exported",
                "resources":if lifecycle {"worker_reported"} else {"not_recorded"},"partition_failures":"not_evaluated",
                "failure_messages":if failure_messages {"redacted"} else {"not_exported"},
                "cross_source_order":"not_claimed","input_reads":"not_proven"},
            "collections":listed,"derived":derived}});
    let root_bytes = files.finish_value(&root)?;
    let root: Value = serde_json::from_slice(&root_bytes).map_err(|_| INVALID)?;
    Ok(Projected {
        root,
        root_bytes,
        files,
    })
}

/// What the newest plan revision that declares `structures`' asset says it
/// is and who owns it (R32-G07): `description`, the owner names as
/// `owners`, the tags as `tags` (`key`, or `key:value`), and the full
/// declaration as `declared`, marked `origin: "declared"`. Newest is by the
/// latest submission (then run ID) of an invocation of that revision. When
/// the newest revision declares none of them, the fields stay null and
/// `declared` is absent.
fn described_asset(data: &mut Value, srcs: &[Src<'_>], structures: &[(usize, usize)]) {
    let newest = structures.iter().max_by_key(|(si, k)| {
        let src = &srcs[*si];
        let revision = &src.s.structures[*k].revision;
        let latest = src
            .s
            .invocations
            .iter()
            .filter(|inv| &inv.id.revision == revision)
            .map(|inv| (inv.submitted_at_ms, inv.id.run.as_str()))
            .max();
        (latest, revision.as_str(), src.inc)
    });
    let Some((si, k)) = newest else {
        return;
    };
    let src = &srcs[*si];
    let st = &src.s.structures[*k];
    if !st.is_described() {
        return;
    }
    let mut declared = json!({"origin":"declared","deployment":deployment_ref(src.inc),
        "revision":st.revision});
    if let Some(description) = &st.description {
        data["description"] = json!(description);
        declared["description"] = json!(description);
    }
    if !st.owners.is_empty() {
        data["owners"] = st.owners.iter().map(|(name, _)| json!(name)).collect();
        declared["owners"] = st
            .owners
            .iter()
            .map(|(name, kind)| match kind {
                Some(kind) => json!({"name":name,"type":kind}),
                None => json!({"name":name}),
            })
            .collect();
    }
    if !st.tags.is_empty() {
        data["tags"] = st
            .tags
            .iter()
            .map(|(key, value)| match value {
                Some(value) => json!(format!("{key}:{value}")),
                None => json!(key),
            })
            .collect();
        declared["tags"] = st
            .tags
            .iter()
            .map(|(key, value)| match value {
                Some(value) => json!({"key":key,"value":value}),
                None => json!({"key":key}),
            })
            .collect();
    }
    data["declared"] = declared;
}

/// The declared facts of `task` from the newest plan revision its retained
/// invocations ran (by submission, then run), when the source records them:
/// its code location, docstring, retry policy, DATA inputs, output slots and
/// the asset roles its parameters bind. A source without plan facts keeps
/// the run-graph fields alone.
fn declared_task(
    data: &mut Value,
    s: &CatalogWorkspaceSource,
    inc: &str,
    task: &str,
    members: &[usize],
) {
    let newest = members
        .iter()
        .map(|n| &s.invocations[*n])
        .max_by(|a, b| (a.submitted_at_ms, &a.id.run).cmp(&(b.submitted_at_ms, &b.id.run)));
    let Some(revision) = newest.map(|inv| inv.id.revision.as_str()) else {
        return;
    };
    let Some(facts) = s.facts.task(revision, task) else {
        return;
    };
    data["code"] = match &facts.code {
        Some(code) => {
            let reference = match (&code.file, code.line) {
                (Some(file), Some(line)) => format!("{file}:{line}"),
                _ => format!("{}.{}", code.module, code.function),
            };
            let mut code = json!({"ref":reference,"revision":revision,"kind":code.kind,
                "module":code.module,"function":code.function,"file":code.file,
                "line":code.line,"bundle":code.bundle});
            // Only an export with `generate.source-in-exports` keeps it.
            if let Some(source) = &facts.source {
                code["source"] = json!(source);
            }
            code
        }
        None => Value::Null,
    };
    data["description"] = json!(facts.description);
    // No declared policy is no retries: the engine runs the body once.
    data["retry_policy"] = facts
        .retry_policy
        .clone()
        .unwrap_or_else(|| json!({"max_retries":0}));
    data["inputs"] = facts
        .inputs
        .iter()
        .map(|i| {
            json!({"parameter":i.parameter,"task":task_ref(inc, &i.task),"slot":i.slot,
                "optional":i.optional})
        })
        .collect();
    data["outputs"] = facts
        .outputs
        .iter()
        .map(|o| json!({"slot":o.slot,"required":o.required,"codec":o.codec}))
        .collect();
    let mut roles = Vec::new();
    for st in s.structures.iter().filter(|st| st.revision == revision) {
        for b in st.bound.iter().filter(|b| b.task == task) {
            roles.push(json!({"parameter":b.parameter,"asset":asset_ref(&st.asset),
                "roles":st.roles,"uses":b.uses,"uses_origin":b.uses_origin}));
        }
    }
    roles.sort_by(|a, b| a["parameter"].as_str().cmp(&b["parameter"].as_str()));
    data["roles"] = Value::Array(roles);
}

fn invocation_json(src: &Src<'_>, n: usize, links: Option<&Value>) -> Result<Value, Error> {
    let s = src.s;
    let inv = &s.invocations[n];
    let receipt = src.receipt[n].map(|r| &s.receipts[r]);
    let tries = src.attempts[n].clone();
    let first = tries.clone().next().map(|k| &s.attempts[k].lifecycle);
    let last = tries.clone().last().map(|k| &s.attempts[k].lifecycle);
    let predecessors: Vec<Value> = inv
        .predecessors
        .iter()
        .map(|task| {
            json!({"type":"invocation","deployment":src.inc,"run":inv.id.run,
                "revision":inv.id.revision,"task":task})
        })
        .collect();
    let mut data = json!({"type":"invocation","deployment":deployment_ref(src.inc),
        "run":run_ref(src.inc, &inv.id.run),"revision":inv.id.revision,"task":inv.id.task,
        "partition_key":null,"status":src.status[n],"epoch":inv.epoch,
        "definition":inv.definition,
        "accepted_attempt":receipt.map(|r| attempt_ref(src.inc, &r.attempt)),
        "commit":receipt.map(|r| r.commit.clone()),
        "outcome_digest":receipt.map(|r| r.outcome.clone()),
        "input_route":src.route,"predecessors":predecessors,
        "submitted_at":at(inv.submitted_at_ms)?,
        "started_at":at(first.and_then(|l| l.claimed_at_ms))?,
        "finished_at":at(if receipt.is_some() { last.and_then(|l| l.ended_at_ms) } else { None })?,
        "accepted_at":at(src.accepted_at(n))?,
        "counts":{"attempts":tries.len(),
            "inputs":src.inputs.get(&n).map_or(0, Vec::len),
            "consumers":src.consumers.get(&n).map_or(0, Vec::len),
            "materializations":src.outputs.get(&n).map_or(0, |ks| ks.iter()
                .filter(|k| s.partitions[**k].kind == WorkspaceOutputKind::Materialized).count())}});
    // Accepted values: metadata only, from the accepted commit's output rows.
    if s.facts.values_recorded {
        data["outputs"] = receipt
            .map(|r| {
                s.facts
                    .values_of(&r.commit)
                    .iter()
                    .map(|v| {
                        json!({"slot":v.slot,"bytes":v.bytes,"version":v.version,"codec":v.codec,
                            "representation":v.representation,"format":v.format,
                            "schema":v.schema.as_ref().map(schema_json)})
                    })
                    .collect()
            })
            .unwrap_or_else(|| Value::Array(Vec::new()));
    }
    if let Some(gate) = s.facts.gate(&inv.id.run, &inv.id.task) {
        gate_json(&mut data, src.inc, &s.facts, gate)?;
    }
    let pins = s.facts.slice_pins_of(&inv.id.run, &inv.id.task);
    if !pins.is_empty() {
        data["asset_inputs"] =
            Value::Array(pins.iter().map(|pin| slice_pin_json(src, pin)).collect());
    }
    if let Some(links) = links {
        data["links"] = links.clone();
    }
    Ok(data)
}

/// One pinned input slice: the record it names (a materialization for a
/// value, coverage for an empty slice), and the run that wrote it.
fn slice_pin_json(src: &Src<'_>, pin: &flow_store::native_task::CatalogWorkspaceSlicePin) -> Value {
    let record = pin.commit.as_deref().and_then(|commit| {
        let kind = match pin.state.as_str() {
            "bound" => "materialization",
            "empty" => "coverage",
            _ => return None,
        };
        Some(
            json!({"type":kind,"id":flow_engine::assets::materialization_id(
            &src.s.deployment.namespace, commit, &pin.asset, pin.key.as_deref())}),
        )
    });
    json!({"parameter":pin.parameter,"asset":asset_ref(&pin.asset),"partition_key":pin.key,
        "state":pin.state,"record":record,
        "source_run":pin.source_run.as_deref().map(|r| run_ref(src.inc, r)),
        "epoch":pin.epoch})
}

fn stream_ref(incarnation: &str, stream: &str) -> Value {
    json!({"type":"stream","id":stream,"deployment":incarnation})
}

/// An ordered or gated invocation's `order` (the stream units it occupies)
/// and `gate_decisions` (guard 9's retained decisions, each gate tree as
/// stored).
fn gate_json(
    data: &mut Value,
    inc: &str,
    facts: &flow_store::native_task::CatalogWorkspaceFacts,
    gate: &flow_store::native_task::CatalogWorkspaceGate,
) -> Result<(), Error> {
    let label = |stream: &str, position: &str| {
        let stream = facts
            .streams
            .binary_search_by(|s| s.name.as_str().cmp(stream))
            .ok()
            .map(|at| &facts.streams[at])?;
        stream
            .units
            .binary_search_by(|u| u.position.as_str().cmp(position))
            .ok()
            .map(|at| stream.units[at].label.clone())
    };
    data["order"] = gate
        .units
        .iter()
        .map(|(stream, position)| {
            json!({"stream":stream_ref(inc, stream),"position":position,
                "label":label(stream, position)})
        })
        .collect();
    data["gate_decisions"] = gate
        .decisions
        .iter()
        .map(|d| {
            Ok(json!({"epoch":d.epoch,"kind":d.kind,
                "gates":serde_json::from_str::<Value>(&d.gates).map_err(|_| UNAVAILABLE)?,
                "cut_at":at(Some(d.cut_ms))?,"decided_at":at(Some(d.decided_at_ms))?}))
        })
        .collect::<Result<Vec<_>, Error>>()?
        .into();
    Ok(())
}

/// One ordered stream's resource and its `units` relation, newest
/// position first.
fn stream_rows(
    files: &mut files::Files,
    rows: &mut BTreeMap<&'static str, Vec<Value>>,
    inc: &str,
    stream: &flow_store::native_task::CatalogWorkspaceStream,
) -> Result<(), Error> {
    let sref = stream_ref(inc, &stream.name);
    let units: Vec<Value> = stream
        .units
        .iter()
        .rev()
        .map(|u| {
            let evidence = match (&u.commit, &u.run, &u.task) {
                (Some(commit), Some(run), Some(task)) => json!({"commit":commit,
                    "run":run_ref(inc, run),"task":task_ref(inc, task),
                    "accepted_at":at(u.accepted_at_ms)?}),
                _ => Value::Null,
            };
            let occupants: Vec<Value> = u
                .occupants
                .iter()
                .map(|(run, revision, task, state)| {
                    json!({"invocation":{"type":"invocation","deployment":inc,"run":run,
                        "revision":revision,"task":task},"state":state})
                })
                .collect();
            Ok(
                json!({"type":"stream_unit","id":u.position,"deployment":deployment_ref(inc),
                "stream":sref,"position":u.position,"label":u.label,"revision":u.revision,
                "facts":u.facts,"grouped":u.grouped,"evidence":evidence,
                "changed_at":at(Some(u.changed_at_ms))?,"occupants":occupants}),
            )
        })
        .collect::<Result<_, Error>>()?;
    let marks: Vec<Value> = stream
        .marks
        .iter()
        .map(|m| {
            Ok(json!({"action":m.action,
                "position":(!m.position.is_empty()).then_some(&m.position),
                "value":m.value,"actor":m.actor,"explanation":m.explanation,
                "at":at(Some(m.at_ms))?}))
        })
        .collect::<Result<_, Error>>()?;
    let newest = stream
        .units
        .iter()
        .rev()
        .find(|u| !u.facts.is_empty())
        .map(|u| u.position.as_str());
    let occupied = stream
        .units
        .iter()
        .map(|u| u.occupants.len())
        .sum::<usize>();
    let open = stream
        .units
        .iter()
        .flat_map(|u| &u.occupants)
        .filter(|(.., state)| {
            flow_store_api::InvocationState::parse(state).is_some_and(|state| !state.is_terminal())
        })
        .count();
    let mut data = json!({"type":"stream","id":stream.name,"deployment":deployment_ref(inc),
        "start":stream.start,"revision":stream.revision,
        "created_at":at(stream.created_at_ms)?,"changed_at":at(stream.changed_at_ms)?,
        "newest_with_facts":newest,"marks":marks,
        "counts":{"units":stream.units.len(),
            "with_facts":stream.units.iter().filter(|u| !u.facts.is_empty()).count(),
            "occupants":occupied,"open_occupants":open}});
    if !units.is_empty() {
        let first = files.relation(&sref, "units", &units)?;
        data["links"] = json!({"units":cursor(first)});
    }
    rows.entry("streams").or_default().push(data);
    Ok(())
}

/// An RFC 3339 tick (`...:SSZ`) as a read-model instant (`...:SS.000Z`).
fn millis(at: &str) -> String {
    match at.strip_suffix('Z') {
        Some(head) if !head.contains('.') => format!("{head}.000Z"),
        _ => at.to_owned(),
    }
}

/// One engine automation's resource, its evaluations relation and rows.
fn automation_rows(
    files: &mut files::Files,
    add_index: &mut impl FnMut(&'static str, &Value, BodyId),
    rows: &mut BTreeMap<&'static str, Vec<Value>>,
    inc: &str,
    auto: &flow_store::native_task::CatalogWorkspaceAutomation,
) -> Result<(), Error> {
    let aref = json!({"type":"automation","id":auto.name,"deployment":inc});
    let explanation = |text: &str| serde_json::from_str::<Value>(text).unwrap_or(Value::Null);
    let evaluations: Vec<Value> = auto
        .evaluations
        .iter()
        .rev()
        .map(|e| {
            let runs: Vec<Value> = auto
                .requests
                .iter()
                .filter(|r| r.evaluation == e.evaluation)
                .filter_map(|r| r.run.as_deref().map(|run| run_ref(inc, run)))
                .collect();
            let skipped = e.result != "requested" && e.result != "advanced";
            Ok(json!({"type":"automation_evaluation",
                "id":format!("{}:{}", auto.name, e.evaluation),
                "deployment":deployment_ref(inc),"automation":aref,"revision":e.evaluation,
                "evaluated_at":at(Some(e.at_ms))?,"result":e.result,
                "skip_reason":skipped.then_some(&e.result),"requests":runs,
                "requested":e.requests,"explanation":explanation(&e.explanation),
                "run":e.run.as_deref().map(|run| run_ref(inc, run))}))
        })
        .collect::<Result<_, Error>>()?;
    let evaluations_first = files.relation(&aref, "evaluations", &evaluations)?;
    let requests: Vec<Value> = auto
        .requests
        .iter()
        .map(|r| {
            Ok(json!({"key":r.key,"state":r.state,"reason":r.reason,
                "run":r.run.as_deref().map(|run| run_ref(inc, run)),
                "created_at":at(Some(r.created_at_ms))?,"outcome":r.outcome,
                "finished_at":at(r.finished_at_ms)?}))
        })
        .collect::<Result<_, Error>>()?;
    let definition: serde_json::Map<String, Value> = auto
        .definition
        .iter()
        .map(|(path, value)| {
            (
                path.clone(),
                serde_json::from_str(value).unwrap_or(Value::Null),
            )
        })
        .collect();
    let spec = ["cron", "every", "calendar", "watch", "when"]
        .iter()
        .find_map(|key| definition.get(*key))
        .map(|value| match value {
            Value::String(text) => text.clone(),
            other => other.to_string(),
        });
    let latest = auto.evaluations.last();
    let data = json!({"type":"automation","id":auto.name,"deployment":deployment_ref(inc),
        "kind":auto.kind,"target":null,"flow":auto.flow,"state":auto.state,
        "spec":spec,"definition":definition,"managed_by":auto.managed_by,
        "enabled":auto.state == "active",
        "last_evaluated_at":at(auto.last_evaluated_at_ms)?,
        "next_due_at":at(auto.next_due_at_ms)?,
        "last_result":auto.last_result,
        "explanation":latest.map(|e| explanation(&e.explanation)),
        "evaluations":auto.evaluation_count,
        "requests":requests,"request_counts":auto.request_counts,
        "description":null,"links":{"evaluations":cursor(evaluations_first)}});
    let body = files.resource(&data)?;
    add_index("automations", &aref, body);
    rows.entry("automations").or_default().push(data);
    rows.entry("automation_evaluations")
        .or_default()
        .extend(evaluations);
    Ok(())
}

fn run_json(src: &Src<'_>, ri: usize, links: Option<&Value>) -> Result<Value, Error> {
    let s = src.s;
    let run = &src.runs[ri];
    let members = run.invocations.clone();
    let statuses: Vec<&str> = members.clone().map(|i| src.status[i]).collect();
    let attempts: usize = members.clone().map(|i| src.attempts[i].len()).sum();
    let workers: BTreeSet<&str> = members
        .clone()
        .flat_map(|i| src.attempts[i].clone())
        .map(|k| s.attempts[k].worker.as_str())
        .collect();
    let revisions: BTreeSet<&str> = members
        .clone()
        .map(|i| s.invocations[i].id.revision.as_str())
        .collect();
    let mut by_status = BTreeMap::<&str, usize>::new();
    for status in &statuses {
        *by_status.entry(status).or_default() += 1;
    }
    let started = s.facts.run_started.get(run.name).map(|by| {
        json!({"kind":by.kind,
            "source":{"type":"automation","id":by.automation,"deployment":src.inc},
            "actor":null,"key":by.key,"scheduled_at":by.scheduled_at.as_deref().map(millis),
            "upstream":by.upstream_run.as_deref().map(|r| run_ref(src.inc, r)),
            "evaluation":by.evaluation})
    });
    let trigger = started.or_else(|| {
        s.trigger_runs.get(run.name).map(|key| {
            let kind = s
                .triggers
                .iter()
                .find(|t| &t.key == key)
                .and_then(|t| t.kind);
            // Only automations of a recorded kind are exported; otherwise the
            // run is known to be triggered, by an automation that is not.
            match kind {
                Some(kind) => json!({"kind":kind,
                "source":{"type":"automation","id":key,"deployment":src.inc},"actor":null}),
                None => json!({"source":null,"actor":null}),
            }
        })
    });
    // Recorded plan budgets of this run's plan revision; null when the
    // store recorded none for it.
    let budgets = s
        .plan_budgets
        .iter()
        .find(|b| b.run == run.name && revisions.contains(b.revision.as_str()))
        .map(|b| {
            json!({"revision":b.revision,"task_ms":b.task_ms,"exchange_ms":b.exchange_ms,
                "staging_ms":b.staging_ms})
        });
    let mut data = json!({"type":"run","id":run.name,"deployment":deployment_ref(src.inc),
        "job":s.facts.run_jobs.get(run.name),"trigger":trigger,"partition_key":null,"revisions":revisions,
        "plan_budgets":budgets,
        "status":run.status,"coverage":"complete",
        "created_at":at(run.created)?,"started_at":at(run.started)?,
        "finished_at":at(run.finished)?,"duration_ms":span(run.started, run.finished),
        "counts":{"invocations":statuses.len(),"attempts":attempts,
            "failed":statuses.iter().filter(|s| matches!(**s, "failed" | "upstream_failed")).count(),
            "retried":members.clone().filter(|i| src.attempts[*i].len() > 1).count(),
            "workers":workers.len()},
        "by_status":by_status});
    let selections = s.facts.selections_of(run.name);
    if !selections.is_empty() {
        data["partitions"] = Value::Array(
            selections
                .iter()
                .map(|p| {
                    let selection: Value =
                        serde_json::from_str(&p.selection).map_err(|_| UNAVAILABLE)?;
                    let domain = s.facts.domain(&p.domain);
                    Ok(json!({"domain":p.domain,"kind":domain.map(|d| &d.kind),
                        "revision":p.revision,"selection":selection,"count":p.count}))
                })
                .collect::<Result<_, Error>>()?,
        );
    }
    if let Some(links) = links {
        data["links"] = links.clone();
    }
    Ok(data)
}

/// The observed schema of an engine materialization's value: the value
/// fact of its commit and slot (`coordinate`).
fn observed_of<'a>(
    src: &Src<'a>,
    p: &CatalogWorkspacePartition,
) -> Option<&'a CatalogWorkspaceSchema> {
    src.s
        .facts
        .values_of(&p.commit)
        .iter()
        .find(|v| v.slot == p.coordinate)
        .and_then(|v| v.schema.as_ref())
}

/// An observed schema as read/2 shows it: names, types, nullability and
/// counts, never a value. `digest` is of the names and types alone.
fn schema_json(schema: &CatalogWorkspaceSchema) -> Value {
    let fields: Vec<Value> = schema
        .fields
        .as_array()
        .map(|fields| fields.iter().map(field_json).collect())
        .unwrap_or_default();
    json!({"digest":schema.digest,"format":schema.format,"fields":fields,
        "dtype":schema.dtype,"rows":schema.rows,"shape":schema.shape})
}

fn field_json(field: &Value) -> Value {
    let mut out = json!({"name":field["name"],"type":field["type"],"nullable":field["nullable"]});
    if let Some(children) = field["fields"].as_array() {
        out["fields"] = Value::Array(children.iter().map(field_json).collect());
    }
    out
}

fn output_json(src: &Src<'_>, k: usize) -> Result<Value, Error> {
    let p = &src.s.partitions[k];
    let asset = p.asset.clone().unwrap_or_else(|| p.binding.clone());
    let producer = src.invocation(&p.producer).ok_or(UNAVAILABLE)?;
    let common = (
        invocation_ref(src.inc, &p.producer),
        run_ref(src.inc, &p.producer.run),
        src.accepted_attempt(producer)
            .map(|a| attempt_ref(src.inc, a)),
        at(src.accepted_at(producer))?,
    );
    Ok(match p.kind {
        WorkspaceOutputKind::Materialized => json!({"type":"materialization",
            "id":p.materialization,"asset":asset_ref(&asset),"partition_key":p.partition,
            "asset_binding":p.binding,"coordinate":p.coordinate,"commit":p.commit,
            "version":p.version,"data_changed":null,
            "producer":common.0,"run":common.1,"attempt":common.2,"accepted_at":common.3,
            "metadata":{"rows":observed_of(src, p).and_then(|o| o.rows),"bytes":p.bytes},
            "consumers":src.applied.get(&p.materialization).cloned().unwrap_or_default()}),
        WorkspaceOutputKind::CompletedEmpty => json!({"type":"coverage",
            "id":p.materialization,"asset":asset_ref(&asset),"partition_key":p.partition,
            "asset_binding":p.binding,"coordinate":p.coordinate,"commit":p.commit,
            "outcome":"completed_empty",
            "producer":common.0,"run":common.1,"attempt":common.2,"accepted_at":common.3}),
    })
}

/// A projection held in memory (tests): the root and every uncompressed
/// pack by SHA-256.
#[cfg(test)]
pub(super) struct Projection {
    root: Value,
    packs: BTreeMap<String, Vec<u8>>,
    files: u64,
    bytes: u64,
}

/// In-memory projection (tests).
#[cfg(test)]
pub(super) fn project(
    generation: &str,
    sources: Vec<CatalogWorkspaceSource>,
) -> Result<Projection, Error> {
    project_with(generation, sources, false)
}

/// In-memory projection (tests), choosing whether failure messages are
/// published, with a 14-day window and no count rule.
#[cfg(test)]
pub(super) fn project_with(
    generation: &str,
    sources: Vec<CatalogWorkspaceSource>,
    failure_messages: bool,
) -> Result<Projection, Error> {
    let window = Window {
        runs_per_flow: 0,
        days: 14,
    };
    project_window(generation, sources, failure_messages, window)
}

/// In-memory projection (tests) under `window`.
#[cfg(test)]
pub(super) fn project_window(
    generation: &str,
    sources: Vec<CatalogWorkspaceSource>,
    failure_messages: bool,
    window: Window,
) -> Result<Projection, Error> {
    let projected = project_into(
        generation,
        select(sources)?,
        Files::memory(generation),
        None,
        None,
        failure_messages,
        window,
    )?;
    let (files, bytes) = (projected.files.files, projected.files.bytes);
    Ok(Projection {
        root: projected.root,
        packs: projected.files.into_packs()?.into_iter().collect(),
        files,
        bytes,
    })
}

/// Read every source, each in its own read-only snapshot, before staging.
/// Execution-engine and old-route databases mix in one selection.
#[cfg(target_os = "linux")]
pub(super) fn read_sources(
    dbs: &[OsString],
    installed: bool,
) -> Result<Vec<CatalogWorkspaceSource>, Error> {
    if dbs.is_empty() || dbs.len() > MAX_SOURCES {
        return Err(Error("INVALID_ARGUMENTS"));
    }
    let mut sources = Vec::with_capacity(dbs.len());
    for db in dbs {
        let db = Path::new(db);
        if installed {
            crate::private_operator_config::validate_private_database(
                db,
                rustix::process::geteuid().as_raw(),
            )
            .map_err(|_| Error("CATALOG_SOURCE_FAILED"))?;
        }
        // An execution-engine deployment is read by the shared v2 reader;
        // any other file by the old-route store's reader.
        if let Some(source) = super::engine_source::sqlite(db)? {
            sources.push(source);
            continue;
        }
        let store =
            SqliteTaskStore::open_read_only(db).map_err(|_| Error("CATALOG_SOURCE_FAILED"))?;
        sources.push(
            store
                .read_workspace_catalog_source()
                .map_err(|_| UNAVAILABLE)?,
        );
    }
    Ok(sources)
}

#[cfg(target_os = "linux")]
pub(super) fn export(
    destination: &Path,
    dbs: &[OsString],
    installed: bool,
    options: &ExportOptions,
) -> Result<Value, Error> {
    // Task source is an execution-engine export's (`export-engine`).
    if options.source {
        return Err(Error("INVALID_ARGUMENTS"));
    }
    publish(destination, read_sources(dbs, installed)?, options)
}

/// Whether [`publish`] of these sources and options would change
/// `destination`: a missing destination, a head that does not serve the
/// generation the sources name, or a generation pruning would remove.
/// Writes nothing and creates no lock (it waits for a publication in
/// progress). The `catalog.export` maintenance job probes with it before it
/// claims.
#[cfg(target_os = "linux")]
pub(super) fn pending(
    destination: &Path,
    sources: Vec<CatalogWorkspaceSource>,
    options: &ExportOptions,
) -> Result<bool, Error> {
    let selection = checked_selection(sources, options)?;
    let generation = selection.generation(options)?;
    let Some(head) = ReadHead::inspect(destination)? else {
        return Ok(true);
    };
    Ok(head.current().as_deref() != Some(generation.as_str())
        || !head.removable(options.keep_generations)?.is_empty())
}

/// The generations of `destination` beyond `keep` (and those staged and
/// never served), as a publish prunes them after the head moved: removed,
/// or with `dry_run` only listed. A destination without a head has none.
/// `rflow maintenance run` prunes with it while a deployment's maintenance
/// is not automatic.
#[cfg(target_os = "linux")]
pub(super) fn prune(
    destination: &Path,
    keep: Option<u32>,
    dry_run: bool,
) -> Result<Vec<String>, Error> {
    if keep == Some(0) {
        return Err(Error("INVALID_ARGUMENTS"));
    }
    let Some(head) = ReadHead::inspect(destination)? else {
        return Ok(Vec::new());
    };
    if dry_run {
        return head.removable(keep);
    }
    drop(head);
    ReadHead::open(destination)?.prune(keep)
}

/// The selection of `sources`, once they and `options` are consistent.
#[cfg(target_os = "linux")]
fn checked_selection(
    sources: Vec<CatalogWorkspaceSource>,
    options: &ExportOptions,
) -> Result<Selection, Error> {
    {
        let mut sorted: Vec<&CatalogWorkspaceSource> = sources.iter().collect();
        sorted.sort_by(|a, b| a.deployment.incarnation.cmp(&b.deployment.incarnation));
        if sorted.is_empty()
            || sorted
                .windows(2)
                .any(|w| w[0].deployment.incarnation == w[1].deployment.incarnation)
            || sorted.iter().any(|s| !s.validate())
        {
            return Err(UNAVAILABLE);
        }
    }
    if !options.window.valid() || options.keep_generations == Some(0) {
        return Err(Error("INVALID_ARGUMENTS"));
    }
    select(sources)
}

/// Seal already-read sources (SQLite or PostgreSQL) as one generation,
/// streaming every file into the staged generation; the head switches only
/// after every file is verified and synced, and older generations are
/// pruned only after that.
///
/// The generation is named by its content ([`Selection::generation`]): when
/// the head already serves it, nothing is staged and the reply says
/// `unchanged`.
#[cfg(target_os = "linux")]
pub(super) fn publish(
    destination: &Path,
    sources: Vec<CatalogWorkspaceSource>,
    options: &ExportOptions,
) -> Result<Value, Error> {
    // Refuse inconsistent selections or unverified browser files before
    // touching the destination. Without rflow-ui only the data is written.
    let app = super::ui_files::installed()?.map_or_else(Vec::new, super::ui_files::UiFiles::app);
    let selection = checked_selection(sources, options)?;
    let generation = selection.generation(options)?;
    let head = ReadHead::open(destination)?;
    let previous = head.current();
    if previous.as_deref() == Some(generation.as_str()) {
        let reply = json!({"generation":generation,"schema":catalog::READ_SCHEMA,
            "cut":selection.digest,"sources":selection.sources.len(),"unchanged":true});
        return finish_reply(reply, &head, options);
    }
    let published_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .ok()
        .and_then(|d| u64::try_from(d.as_millis()).ok());
    let stage = head.stage(&generation)?;
    let projected = project_into(
        &generation,
        selection,
        Files::staged(&generation, stage),
        published_ms,
        previous,
        options.failure_messages,
        options.window,
    )?;
    let reply = json!({"generation":generation,"schema":catalog::READ_SCHEMA,
        "cut":projected.root["data"]["cut"]["digest"],
        "sources":projected.root["data"]["cut"]["sources"].as_array().map_or(0, Vec::len),
        "unchanged":false,
        "files":projected.files.files,"bytes":projected.files.bytes,
        "bodies":projected.files.bodies,"uncompressed_bytes":projected.files.raw_bytes});
    let stage = projected.files.into_stage()?;
    // The web app is the whole frontend of a read-model export.
    let head = stage.finish(&projected.root_bytes, &app)?;
    crash_point("before-prune");
    finish_reply(reply, &head, options)
}

/// Prune after the head is in place and add what was pruned to the reply.
#[cfg(target_os = "linux")]
fn finish_reply(
    mut reply: Value,
    head: &ReadHead,
    options: &ExportOptions,
) -> Result<Value, Error> {
    let pruned = head.prune(options.keep_generations)?;
    reply["window"] = json!(options.window);
    reply["keep_generations"] = json!(options.keep_generations);
    reply["pruned"] = json!(pruned);
    Ok(reply)
}

#[cfg(test)]
mod tests;
