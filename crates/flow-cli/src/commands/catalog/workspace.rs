//! Multi-run workspace catalog (R32-M5-02 / M5-04) as the versioned
//! `rustflow.read/1` read model: canonical paged collections, point-read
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
//! only unique within one deployment. Every file is a body a live
//! `GET /v1/...` could return; `next` cursors are opaque sealed references.
//! Facts the native store does not record (attempt lifecycle instants before
//! the lifecycle records, run job, automation specs, ...) are `null`.
use super::*;
use flow_store::native_task::{
    CatalogWorkspaceAttempt, CatalogWorkspaceEdge, CatalogWorkspaceSource, WorkspaceAttemptState,
    WorkspaceInvocationState, WorkspaceOutputKind,
};
use std::collections::{BTreeMap, BTreeSet};

mod derived;
mod files;
pub(super) use files::ReadStage;
use files::{Files, IndexRow};

pub(super) const MAX_SOURCES: usize = 8;
/// Rows per canonical collection page and per relation page (pages are also
/// bounded to about 192 KiB).
const PAGE_ROWS: usize = 500;
const RELATION_ROWS: usize = 200;
/// Default run window (D9): runs created within this many days before the
/// cut. Runs whose creation is not recorded are always included.
const WINDOW_MS: i64 = 14 * 86_400_000;
const SELECTION: &str = "rustflow.sqlite-workspace-catalog/1";
const FORMAT_VERSION: &str = "1.1";
const INVALID: Error = Error("INVALID_CATALOG_PAGE");
const UNAVAILABLE: Error = Error("CATALOG_SELECTION_UNAVAILABLE");

/// RFC 3339 UTC instant with millisecond precision from Unix milliseconds.
fn instant(ms: u64) -> Result<String, Error> {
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
    /// Edges into each invocation and outputs of each invocation.
    inputs: BTreeMap<usize, Vec<usize>>,
    outputs: BTreeMap<usize, Vec<usize>>,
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
    fn new(s: &'a CatalogWorkspaceSource, window_from: Option<i64>) -> Result<Self, Error> {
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
            let in_window = match (created, window_from) {
                (Some(created), Some(from)) => created >= from,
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
        let mut inputs = BTreeMap::<usize, Vec<usize>>::new();
        for (k, e) in s.edges.iter().enumerate() {
            let at = s
                .invocations
                .binary_search_by(|i| i.id.cmp(&e.consumer))
                .map_err(|_| UNAVAILABLE)?;
            inputs.entry(at).or_default().push(k);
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
            outputs,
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
        let error = match (&l.failure, self.attempt_status[k]) {
            (Some(text), "failed" | "unknown_effects") => {
                let (class, message) = text.split_once(": ").unwrap_or((text.as_str(), ""));
                json!({"class":class,"message":if message.is_empty() {Value::Null} else {json!(message)}})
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
            "placement_revision":a.placement_revision.map(|r| r.to_string()),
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
    unpartitioned: bool,
    /// (source, output index), materialized and completed-empty.
    outputs: Vec<(usize, usize)>,
    /// (source, check index).
    checks: Vec<(usize, usize)>,
    /// (source, hold index) of holds whose scope names this asset.
    holds: Vec<(usize, usize)>,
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
    root: Value,
    files: Files,
}

/// Pure projection of already-read sources into sealed files. No store or
/// clock; `published_ms` and `previous` describe the publication.
fn project_into(
    generation: &str,
    mut sources: Vec<CatalogWorkspaceSource>,
    mut files: Files,
    published_ms: Option<u64>,
    previous: Option<String>,
) -> Result<Projected, Error> {
    sources.sort_by(|a, b| a.deployment.incarnation.cmp(&b.deployment.incarnation));
    let namespace = validate_sources(&sources)?;
    let cut_ms = sources
        .iter()
        .map(|s| s.captured_at_ms)
        .max()
        .ok_or(UNAVAILABLE)?;
    let lifecycle = sources.iter().all(|s| s.lifecycle);
    let window_from = i64::try_from(cut_ms).map_err(|_| INVALID)? - WINDOW_MS;
    let srcs = sources
        .iter()
        .map(|s| Src::new(s, Some(window_from)))
        .collect::<Result<Vec<_>, _>>()?;
    let mut index = BTreeMap::<&str, Vec<IndexRow>>::new();
    let mut add_index = |collection: &'static str, reference: Value, resource: Value| {
        index.entry(collection).or_default().push(IndexRow {
            key: index_key(&reference),
            reference,
            resource,
        });
    };
    let mut cuts = Vec::new();
    let mut assets = BTreeMap::<String, Asset>::new();
    // Collection rows that are cheap to keep; high-volume ones (attempts,
    // invocations) are regenerated from the typed sources when sealed.
    let mut rows = BTreeMap::<&str, Vec<Value>>::new();
    let mut run_rows = Vec::new();
    let mut invocation_links = Vec::new();
    let mut materialization_rows = Vec::new();
    let mut coverage_rows = Vec::new();
    let mut check_rows = Vec::new();
    let mut lineage_rows = Vec::new();
    let mut task_rows = Vec::new();
    let mut tasks_seen = Vec::new();
    for (si, src) in srcs.iter().enumerate() {
        let s = src.s;
        let inc = src.inc;
        // The cut identifies native evidence, not when it was read.
        let mut hasher = identity::BlobHasher::default();
        {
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
        }
        let (cut, _) = hasher.finish();
        // Asset identity and labels.
        for (k, p) in s.partitions.iter().enumerate() {
            let id = p.asset.clone().unwrap_or_else(|| p.binding.clone());
            let asset = assets.entry(id).or_default();
            asset.key = p.asset.clone();
            match (&p.partition, &p.calendar_contract) {
                (Some(_), Some(calendar)) => {
                    asset.calendars.insert(calendar.clone());
                }
                (None, None) => asset.unpartitioned = true,
                _ => return Err(UNAVAILABLE),
            }
            asset.outputs.push((si, k));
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
        for e in &s.edges {
            lineage_rows.push(lineage_edge(inc, e)?);
        }
        // Per-invocation relations and resources.
        let in_window: Vec<bool> = {
            let mut v = vec![false; s.invocations.len()];
            for run in &src.runs {
                for i in run.invocations.clone() {
                    v[i] = run.in_window;
                }
            }
            v
        };
        let mut links = vec![None; s.invocations.len()];
        for (n, inv) in s.invocations.iter().enumerate() {
            if !in_window[n] {
                continue;
            }
            let iref = invocation_ref(inc, &inv.id);
            let tries = src.attempts[n].clone();
            // An empty relation is not a file: the invocation's `counts`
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
                link.insert("attempts".into(), first);
            }
            let edges = src
                .inputs
                .get(&n)
                .map(|ks| {
                    ks.iter()
                        .map(|k| lineage_edge(inc, &s.edges[*k]))
                        .collect::<Result<Vec<_>, _>>()
                })
                .transpose()?
                .unwrap_or_default();
            if !edges.is_empty() {
                link.insert("inputs".into(), files.relation(&iref, "inputs", &edges)?);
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
                link.insert(
                    "materializations".into(),
                    files.relation(&iref, "materializations", &produced)?,
                );
            }
            let link = Value::Object(link);
            let data = invocation_json(src, n, Some(&link))?;
            let file = files.resource(&data)?;
            add_index("invocations", iref, file);
            links[n] = Some(link);
        }
        // Runs.
        let mut run_refs = Vec::new();
        for (ri, run) in src.runs.iter().enumerate() {
            if !run.in_window {
                continue;
            }
            let rref = run_ref(inc, run.name);
            // Members as full invocation resources, so a run page needs no
            // point read per invocation.
            let members: Vec<Value> = run
                .invocations
                .clone()
                .map(|i| invocation_json(src, i, links[i].as_ref()))
                .collect::<Result<_, _>>()?;
            let tries: Vec<usize> = run
                .invocations
                .clone()
                .flat_map(|i| src.attempts[i].clone())
                .collect();
            let attempts_first = files.chain(
                "page",
                &[("subject", rref.clone()), ("relation", json!("attempts"))],
                tries.len(),
                RELATION_ROWS,
                |i| src.attempt_json(tries[i]),
            )?;
            let invocations_first = files.relation(&rref, "invocations", &members)?;
            let data = run_json(
                src,
                ri,
                Some(&json!({"attempts":attempts_first,"invocations":invocations_first})),
            )?;
            let file = files.resource(&data)?;
            add_index("runs", rref.clone(), file);
            run_rows.push((run.created, data));
            run_refs.push(rref);
        }
        invocation_links.push(links);
        // Tasks: one per (deployment, task name), over every retained invocation.
        let mut by_task = BTreeMap::<&str, Vec<usize>>::new();
        for (n, inv) in s.invocations.iter().enumerate() {
            by_task.entry(inv.id.task.as_str()).or_default().push(n);
        }
        for (task, members) in &by_task {
            let tref = task_ref(inc, task);
            let tries: Vec<usize> = members
                .iter()
                .filter(|n| in_window[**n])
                .flat_map(|n| src.attempts[*n].clone())
                .collect();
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
            let data = json!({"type":"task","id":task,"deployment":deployment_ref(inc),
                "group":null,"owners":null,"code":null,
                "definitions":definitions,
                "retry_policy":if retry.len() == 1 {json!({"max_retries":retry.first()})} else {Value::Null},
                "recovery":null,"inputs":null,"outputs":null,
                "placement_selector":null,
                // Which assets: the lineage adjacency's task-to-asset edges.
                "counts":{"invocations":members.len(),"attempts":tries.len(),
                    "produced_assets":outputs.len()},
                "links":{"attempts":attempts_first}});
            let file = files.resource(&data)?;
            add_index("tasks", tref, file);
            task_rows.push(data);
            tasks_seen.push((si, task.to_string()));
        }
        // Workers.
        let mut by_worker = BTreeMap::<&str, Vec<usize>>::new();
        for (k, a) in s.attempts.iter().enumerate() {
            if in_window[a.invocation] {
                by_worker.entry(a.worker.as_str()).or_default().push(k);
            }
        }
        for w in &s.workers {
            let wref = worker_ref(inc, &w.incarnation);
            let tries = by_worker.remove(w.incarnation.as_str()).unwrap_or_default();
            let attempts_first = files.chain(
                "page",
                &[("subject", wref.clone()), ("relation", json!("attempts"))],
                tries.len(),
                RELATION_ROWS,
                |i| src.attempt_json(tries[i]),
            )?;
            let runtime = w
                .runtime
                .as_deref()
                .and_then(|r| serde_json::from_str::<Value>(r).ok())
                .filter(Value::is_object);
            let last_seen = s
                .attempts
                .iter()
                .filter(|a| a.worker == w.incarnation)
                .filter_map(|a| {
                    a.lifecycle
                        .last_renewed_at_ms
                        .max(a.lifecycle.claimed_at_ms)
                        .max(a.lifecycle.ended_at_ms)
                })
                .max();
            let data = json!({"type":"worker","id":w.incarnation,"deployment":deployment_ref(inc),
                "logical_id":w.logical_id,"pools":null,"task_groups":null,"labels":null,
                "runtime":runtime,"admission":null,"registered_at":at(w.registered_at_ms)?,
                "last_heartbeat_at":at(last_seen)?,
                "host":if w.host.is_some() {json!({"name":w.host,"cpus":null,"memory_bytes":null})} else {Value::Null},
                "capacity":if w.slots.is_some() {json!({"slots":w.slots})} else {Value::Null},
                "slot":w.slot,
                "links":{"attempts":attempts_first}});
            let file = files.resource(&data)?;
            add_index("workers", wref, file);
            rows.entry("workers").or_default().push(data);
        }
        // Attempts by a worker the registry does not list are refused.
        if !by_worker.is_empty() {
            return Err(UNAVAILABLE);
        }
        // Outputs and checks.
        for (k, p) in s.partitions.iter().enumerate() {
            let row = output_json(src, k)?;
            match p.kind {
                WorkspaceOutputKind::Materialized => materialization_rows.push(row),
                WorkspaceOutputKind::CompletedEmpty => coverage_rows.push(row),
            }
        }
        let materialized: BTreeMap<&str, usize> = s
            .partitions
            .iter()
            .enumerate()
            .filter(|(_, p)| p.kind == WorkspaceOutputKind::Materialized)
            .map(|(k, p)| (p.materialization.as_str(), k))
            .collect();
        for (k, c) in s.checks.iter().enumerate() {
            let Some(&m) = materialized.get(c.materialization.as_str()) else {
                continue;
            };
            let p = &s.partitions[m];
            let asset = p.asset.clone().unwrap_or_else(|| p.binding.clone());
            let evaluator = src.invocation(&c.evaluator).ok_or(UNAVAILABLE)?;
            let row = json!({"type":"check_result",
                "id":digest_id("check_result", &json!([inc, c.commit, c.contract, c.materialization]))?,
                "asset":asset_ref(&asset),"check":c.contract,"partition_key":p.partition,
                "materialization":{"type":"materialization","id":c.materialization},
                "outcome":match c.verdict {"pass" => "passed", "fail" => "failed", _ => "unavailable"},
                "verdict":c.verdict,"severity":null,
                "evaluated_at":at(src.accepted_at(evaluator))?,
                "evaluator":invocation_ref(inc, &c.evaluator),"commit":c.commit,
                "value":null,"detail":null});
            assets.entry(asset).or_default().checks.push((si, k));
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
            let file = files.resource(&data)?;
            add_index("recovery_holds", href, file);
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
                "description":null,"links":{"evaluations":evaluations_first}});
            let file = files.resource(&data)?;
            add_index("automations", aref, file);
            rows.entry("automations").or_default().push(data);
            rows.entry("automation_evaluations")
                .or_default()
                .extend(evaluations);
        }
        // Deployment.
        let dref = deployment_ref(inc);
        let runs_first = files.relation(&dref, "runs", &run_refs)?;
        let data = json!({"type":"deployment","id":inc,"namespace":namespace,
            "backend":s.backend,"active":true,"links":{"runs":runs_first}});
        let file = files.resource(&data)?;
        add_index("deployments", dref.clone(), file);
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
    // Assets.
    let mut asset_rows = Vec::new();
    let mut summaries = Vec::new();
    for (id, asset) in &assets {
        // One partitioning per asset key across every source, or refuse.
        let partitioning = match (&asset.key, asset.calendars.len(), asset.unpartitioned) {
            (None, ..) => Value::Null,
            (Some(_), 0, _) => json!({"dimensions":[]}),
            (Some(_), 1, false) => json!({"dimensions":[{"name":"civil_day","kind":"civil_day",
                "calendar_contract":asset.calendars.first()}]}),
            _ => return Err(UNAVAILABLE),
        };
        let aref = asset_ref(id);
        let mut materializations = Vec::new();
        let mut coverage = Vec::new();
        let mut latest: BTreeMap<String, (Option<i64>, Value)> = BTreeMap::new();
        for (si, k) in &asset.outputs {
            let src = &srcs[*si];
            let p = &src.s.partitions[*k];
            let row = output_json(src, *k)?;
            let producer = src.invocation(&p.producer).ok_or(UNAVAILABLE)?;
            let accepted = src.accepted_at(producer);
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
        // Newest first where acceptance is recorded, then by ID.
        let newest = |rows: &mut Vec<(Option<i64>, Value)>| {
            rows.sort_by(|a, b| {
                b.0.cmp(&a.0)
                    .then_with(|| a.1["id"].as_str().cmp(&b.1["id"].as_str()))
            });
            rows.drain(..).map(|(_, v)| v).collect::<Vec<_>>()
        };
        let materializations = newest(&mut materializations);
        let coverage = newest(&mut coverage);
        let mut partitions: Vec<Value> = latest.into_values().map(|(_, v)| v).collect();
        partitions.reverse();
        let mut checks: Vec<Value> = asset
            .checks
            .iter()
            .map(|(si, k)| {
                let src = &srcs[*si];
                let c = &src.s.checks[*k];
                check_rows
                    .iter()
                    .find(|row| {
                        row["evaluator"] == invocation_ref(src.inc, &c.evaluator)
                            && row["check"] == c.contract
                            && row["materialization"]["id"] == c.materialization
                    })
                    .cloned()
                    .ok_or(INVALID)
            })
            .collect::<Result<_, _>>()?;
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
        let links = json!({
            "materializations":files.relation(&aref, "materializations", &materializations)?,
            "coverage_records":files.relation(&aref, "coverage_records", &coverage)?,
            "partitions":files.relation(&aref, "partitions", &partitions)?,
            "check_results":files.relation(&aref, "check_results", &checks)?,
        });
        let contracts: BTreeSet<&str> = checks.iter().filter_map(|c| c["check"].as_str()).collect();
        let mut data = json!({"type":"asset","id":id,"key":asset.key,
            "kind":if asset.key.is_some() {json!("asset")} else {Value::Null},
            "group":null,"owners":null,"tags":null,"description":null,
            "partitioning":partitioning,"producer":producer,"consumers":null,
            "checks":contracts,
            "latest_materialization":materializations.first()
                .map(|m| json!({"type":"materialization","id":m["id"]})),
            "lineage_source":"accepted_receipts","code":null,"links":links});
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
        data["summary"] = derived::asset_summary(
            &mut files,
            &aref,
            &[
                ("materializations", &materializations),
                ("coverage_records", &coverage),
                ("partitions", &facts.partitions),
                ("check_results", &facts.checks),
            ],
            derived::asset_status(&facts),
        )?;
        let file = files.resource(&data)?;
        add_index("assets", aref, file);
        summaries.push(derived::AssetFacts {
            data: data.clone(),
            ..facts
        });
        asset_rows.push(data);
    }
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
    for ((inc, task, asset), mut edge) in produced {
        edge["id"] = json!(digest_id("lineage_edge", &json!([inc, task, asset]))?);
        lineage_rows.push(edge);
    }
    // Canonical collections.
    let mut listed = serde_json::Map::new();
    let mut put = |files: &mut Files, name: &str, rows: &[Value]| -> Result<(), Error> {
        let first = files.page_rows(&[("collection", json!(name))], rows, PAGE_ROWS)?;
        listed.insert(name.into(), json!({"first":first,"total":rows.len()}));
        Ok(())
    };
    let by_id =
        |rows: &mut Vec<Value>| rows.sort_by(|a, b| a["id"].as_str().cmp(&b["id"].as_str()));
    put(
        &mut files,
        "deployments",
        &rows.remove("deployments").unwrap_or_default(),
    )?;
    // Runs: newest recorded creation first, then by deployment and ID.
    run_rows.sort_by(|a, b| {
        b.0.cmp(&a.0).then_with(|| {
            (a.1["deployment"]["id"].as_str(), a.1["id"].as_str())
                .cmp(&(b.1["deployment"]["id"].as_str(), b.1["id"].as_str()))
        })
    });
    let run_rows: Vec<Value> = run_rows.into_iter().map(|(_, v)| v).collect();
    put(&mut files, "runs", &run_rows)?;
    // Invocations and attempts in the window, regenerated per page.
    let mut invocation_order = Vec::new();
    let mut attempt_order = Vec::new();
    for (si, src) in srcs.iter().enumerate() {
        for run in src.runs.iter().filter(|r| r.in_window) {
            for n in run.invocations.clone() {
                invocation_order.push((si, n));
                for k in src.attempts[n].clone() {
                    let l = &src.s.attempts[k].lifecycle;
                    attempt_order.push((l.ready_at_ms.or(l.claimed_at_ms), si, k));
                }
            }
        }
    }
    // Attempts: newest recorded readiness first.
    attempt_order.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| (a.1, a.2).cmp(&(b.1, b.2))));
    let first = files.chain(
        "page",
        &[("collection", json!("invocations"))],
        invocation_order.len(),
        PAGE_ROWS,
        |i| {
            let (si, n) = invocation_order[i];
            invocation_json(&srcs[si], n, invocation_links[si][n].as_ref())
        },
    )?;
    listed.insert(
        "invocations".into(),
        json!({"first":first,"total":invocation_order.len()}),
    );
    let first = files.chain(
        "page",
        &[("collection", json!("attempts"))],
        attempt_order.len(),
        PAGE_ROWS,
        |i| {
            let (_, si, k) = attempt_order[i];
            srcs[si].attempt_json(k)
        },
    )?;
    listed.insert(
        "attempts".into(),
        json!({"first":first,"total":attempt_order.len()}),
    );
    let mut put = |files: &mut Files, name: &str, rows: &[Value]| -> Result<(), Error> {
        let first = files.page_rows(&[("collection", json!(name))], rows, PAGE_ROWS)?;
        listed.insert(name.into(), json!({"first":first,"total":rows.len()}));
        Ok(())
    };
    put(&mut files, "tasks", &task_rows)?;
    put(
        &mut files,
        "workers",
        &rows.remove("workers").unwrap_or_default(),
    )?;
    put(&mut files, "assets", &asset_rows)?;
    by_id(&mut materialization_rows);
    put(&mut files, "materializations", &materialization_rows)?;
    by_id(&mut coverage_rows);
    put(&mut files, "coverage_records", &coverage_rows)?;
    by_id(&mut check_rows);
    put(&mut files, "check_results", &check_rows)?;
    put(
        &mut files,
        "recovery_holds",
        &rows.remove("recovery_holds").unwrap_or_default(),
    )?;
    put(
        &mut files,
        "automations",
        &rows.remove("automations").unwrap_or_default(),
    )?;
    put(
        &mut files,
        "automation_evaluations",
        &rows.remove("automation_evaluations").unwrap_or_default(),
    )?;
    by_id(&mut lineage_rows);
    put(&mut files, "lineage_edges", &lineage_rows)?;
    // Derived files.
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
    let derived = derived::project(
        &mut files,
        &derived::Inputs {
            srcs: &srcs,
            assets: &summaries,
            tasks: &task_rows,
            runs: &run_rows,
            lineage: &lineage_rows,
            open_work: &open_work,
            attempt_order: &attempt_order,
        },
        id_index,
    )?;
    let pinned = cuts
        .iter()
        .map(|cut| json!({"deployment":cut["deployment"]["id"],"read_cut":cut["read_cut"]}))
        .collect::<Vec<_>>();
    let selection =
        serde_json::to_vec(&json!({"selection":SELECTION,"namespace":namespace,"sources":pinned}))
            .map_err(|_| INVALID)?;
    let digest = identity::blob_digest(&selection);
    let captured_at = sources
        .iter()
        .map(|s| s.captured_at_ms)
        .min()
        .ok_or(UNAVAILABLE)?;
    let recorded = |yes: bool| if yes { "complete" } else { "not_recorded" };
    let automations_known = sources
        .iter()
        .all(|s| s.triggers.iter().all(|t| t.kind.is_some()));
    let root = json!({"schema":catalog::READ_SCHEMA,"generation":generation,"kind":"resource",
        "data":{"type":"export","id":generation,
            "format":{"name":"rustflow.read","version":FORMAT_VERSION},
            "namespace":namespace,"captured_at":instant(captured_at)?,
            "published_at":published_ms.map(instant).transpose()?,
            "previous_generation":previous,
            "window":{"from":instant(u64::try_from(window_from.max(0)).map_err(|_| INVALID)?)?,
                "to":instant(cut_ms)?},
            "cut":{"kind":"selected_native_sha256","digest":digest,"sources":cuts},
            "coverage":{"accepted_receipts":"complete","unaccepted_work":"complete",
                "runs":"complete_within_window","attempts":"complete_within_window",
                "recovery_holds":"complete","checks":"accepted_receipts_only",
                "schemas":"not_exported","archives":"not_evaluated","observations":"not_exported",
                "backfills":"not_exported",
                "automation":if automations_known {"complete"} else {"partial"},
                "lifecycle_instants":recorded(lifecycle),"worker_identity":recorded(lifecycle),
                "placement":"not_exported","logs":"not_exported",
                "resources":if lifecycle {"worker_reported"} else {"not_recorded"},"partition_failures":"not_evaluated",
                "cross_source_order":"not_claimed","input_reads":"not_proven"},
            "collections":listed,"derived":derived}});
    Ok(Projected { root, files })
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
            "materializations":src.outputs.get(&n).map_or(0, |ks| ks.iter()
                .filter(|k| s.partitions[**k].kind == WorkspaceOutputKind::Materialized).count())}});
    if let Some(links) = links {
        data["links"] = links.clone();
    }
    Ok(data)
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
    let trigger = s.trigger_runs.get(run.name).map(|key| {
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
    });
    let mut data = json!({"type":"run","id":run.name,"deployment":deployment_ref(src.inc),
        "job":null,"trigger":trigger,"partition_key":null,"revisions":revisions,
        "status":run.status,"coverage":"complete",
        "created_at":at(run.created)?,"started_at":at(run.started)?,
        "finished_at":at(run.finished)?,"duration_ms":span(run.started, run.finished),
        "counts":{"invocations":statuses.len(),"attempts":attempts,
            "failed":statuses.iter().filter(|s| matches!(**s, "failed" | "upstream_failed")).count(),
            "retried":members.clone().filter(|i| src.attempts[*i].len() > 1).count(),
            "workers":workers.len()},
        "by_status":by_status});
    if let Some(links) = links {
        data["links"] = links.clone();
    }
    Ok(data)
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
            "metadata":{"rows":null,"bytes":p.bytes}}),
        WorkspaceOutputKind::CompletedEmpty => json!({"type":"coverage",
            "id":p.materialization,"asset":asset_ref(&asset),"partition_key":p.partition,
            "asset_binding":p.binding,"coordinate":p.coordinate,"commit":p.commit,
            "outcome":"completed_empty",
            "producer":common.0,"run":common.1,"attempt":common.2,"accepted_at":common.3}),
    })
}

/// In-memory projection (tests).
#[cfg(test)]
pub(super) fn project(
    generation: &str,
    sources: Vec<CatalogWorkspaceSource>,
) -> Result<Projection, Error> {
    let projected = project_into(generation, sources, Files::memory(generation), None, None)?;
    projected.files.into_projection(projected.root)
}

/// Read every source, each in its own read-only snapshot, before staging.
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
) -> Result<Value, Error> {
    publish(destination, read_sources(dbs, installed)?)
}

/// The generation the destination currently serves, if it is a read model.
fn previous_generation(destination: &Path) -> Option<String> {
    let bytes = fs::read(destination.join("catalog-v1.json")).ok()?;
    if bytes.len() > flow_inspect::catalog::MAX_READ_FILE_BYTES {
        return None;
    }
    let root: Value = serde_json::from_slice(&bytes).ok()?;
    (root["schema"] == catalog::READ_SCHEMA)
        .then(|| root["generation"].as_str().map(str::to_owned))
        .flatten()
}

/// Seal already-read sources (SQLite or PostgreSQL) as one generation,
/// streaming every file into the staged generation; the head switches only
/// after every file is verified and synced.
#[cfg(target_os = "linux")]
pub(super) fn publish(
    destination: &Path,
    sources: Vec<CatalogWorkspaceSource>,
) -> Result<Value, Error> {
    // Refuse inconsistent selections before touching the destination.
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
    let generation = new_generation()?;
    let previous = previous_generation(destination);
    let published_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .ok()
        .and_then(|d| u64::try_from(d.as_millis()).ok());
    let stage = ReadStage::open(destination, &generation)?;
    let projected = project_into(
        &generation,
        sources,
        Files::staged(&generation, stage),
        published_ms,
        previous,
    )?;
    let reply = json!({"generation":generation,"schema":catalog::READ_SCHEMA,
        "cut":projected.root["data"]["cut"]["digest"],
        "sources":projected.root["data"]["cut"]["sources"].as_array().map_or(0, Vec::len),
        "files":projected.files.files,"bytes":projected.files.bytes});
    let root = projected.root;
    let stage = projected.files.into_stage()?;
    let app: Vec<(&str, &[u8])> = FRONTEND
        .files()
        .into_iter()
        .chain(READ_APP.iter().copied())
        .collect();
    stage.finish(&root, &app)?;
    Ok(reply)
}

#[cfg(test)]
mod tests;
