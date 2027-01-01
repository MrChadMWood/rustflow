//! Derived, rebuildable views of one workspace generation: search shards,
//! asset facets, lineage adjacency, rollups and per-asset summaries. They
//! are never authority; a reader can recompute every value from the
//! canonical collections, and each names what it was derived from.
use super::files::{BodyId, Files, cursor};
use super::{Src, asset_ref, instant, task_ref, worker_ref};
use flow_model::Error;
use serde_json::{Map, Value, json};
use std::collections::{BTreeMap, BTreeSet};

/// Bytes of relation rows an asset summary carries; the rest of each
/// relation stays one cursor away.
const SUMMARY_BYTES: usize = 320 * 1024;
const SUMMARY_MIN_ROWS: usize = 25;
const SEARCH_SHARD_DOCS: usize = 1500;
const LINEAGE_NODES: usize = 1000;
const LINEAGE_EDGES: usize = 300;
/// Run rollups group by job; the native store records no job name, so runs
/// group by their automation, or this name when none started them.
const AD_HOC_JOB: &str = "ad_hoc";

/// Asset health, worst first.
const SEVERITY: [&str; 8] = [
    "held",
    "failed",
    "check_failed",
    "running",
    "check_warning",
    "unknown",
    "healthy",
    "observed",
];

pub(super) struct AssetFacts {
    pub(super) data: Value,
    pub(super) partitions: Vec<Value>,
    pub(super) checks: Vec<Value>,
    /// (open, hold ref) of holds whose scope names this asset.
    pub(super) holds: Vec<(bool, Value)>,
    pub(super) materializations: usize,
}

/// An exported asset and its computed status.
pub(super) struct AssetRow {
    pub(super) data: Value,
    pub(super) status: Value,
}

pub(super) struct Inputs<'a, 'l> {
    pub(super) srcs: &'a [Src<'a>],
    pub(super) assets: &'a [AssetRow],
    pub(super) tasks: &'a [Value],
    /// Exported runs as (source, run index).
    pub(super) runs: &'a [(usize, usize)],
    /// Every lineage edge, generated once.
    pub(super) lineage: &'l mut dyn Iterator<Item = Result<Value, Error>>,
    pub(super) open_work: &'a [(usize, usize)],
    pub(super) attempt_order: &'a [(Option<i64>, usize, usize)],
}

/// The health of one asset from its own records.
pub(super) fn asset_status(facts: &AssetFacts) -> Value {
    let data = &facts.data;
    let open_hold = facts.holds.iter().find(|(open, _)| *open);
    // Latest result per check contract: acceptance decides recency where
    // recorded, then the later commit (as the store orders them).
    let mut latest = BTreeMap::<&str, &Value>::new();
    for c in &facts.checks {
        let check = c["check"].as_str().unwrap_or_default();
        let newer = latest.get(check).is_none_or(|old| {
            (c["evaluated_at"].as_str(), c["commit"].as_str())
                > (old["evaluated_at"].as_str(), old["commit"].as_str())
        });
        if newer {
            latest.insert(check, c);
        }
    }
    // A failed `warn` check is reported as warned; it does not fail health.
    let warned = |c: &&&Value| c["outcome"] == "failed" && c["severity"] == "warn";
    let failed_check = latest
        .values()
        .find(|c| c["outcome"] == "failed" && !warned(c));
    let (health, reason) = if let Some((_, hold)) = open_hold {
        (
            "held",
            json!({"code":"open_recovery_hold","summary":null,"ref":hold}),
        )
    } else if let Some(check) = failed_check {
        (
            "check_failed",
            json!({"code":"failed_check","summary":check["check"],
                "ref":{"type":"check_result","id":check["id"]}}),
        )
    } else if facts.materializations > 0 {
        ("healthy", Value::Null)
    } else {
        (
            "unknown",
            json!({"code":"no_accepted_materialization","summary":null,"ref":null}),
        )
    };
    let mut counts = BTreeMap::<String, usize>::new();
    for p in &facts.partitions {
        *counts
            .entry(p["state"].as_str().unwrap_or("unknown").to_owned())
            .or_default() += 1;
    }
    let partitioned = data["partitioning"]["dimensions"]
        .as_array()
        .map(|d| !d.is_empty());
    let latest_accepted = facts
        .partitions
        .iter()
        .filter_map(|p| p["accepted_at"].as_str())
        .max();
    let latest_key = facts
        .partitions
        .iter()
        .filter_map(|p| p["key"].as_str())
        .max();
    let passed = latest.values().filter(|c| c["outcome"] == "passed").count();
    let warned = latest.values().filter(warned).count();
    let failed = latest.values().filter(|c| c["outcome"] == "failed").count() - warned;
    json!({"asset":asset_ref(data["id"].as_str().unwrap_or_default()),"health":health,
        "reason":reason,"kind":data["kind"],"group":null,"owners":data["owners"],
        "tags":data["tags"],"description":data["description"],"partitioned":partitioned,"producer":data["producer"],
        "latest_accepted_at":latest_accepted,"latest_partition_key":latest_key,
        "recent_partitions":facts.partitions.iter().take(30)
            .map(|p| json!({"key":p["key"],"state":p["state"]})).collect::<Vec<_>>(),
        "partition_counts":if partitioned == Some(true) {json!(counts)} else {Value::Null},
        "checks":if data["checks"].as_array().is_some_and(|c| !c.is_empty()) {
            json!({"passed":passed,"failed":failed,"warned":warned,"total":latest.len()})
        } else { Value::Null }})
}

/// One derived file with the newest rows of each asset relation and the
/// asset's status, so an asset page reads the index leaf, the asset and this
/// summary. Each relation keeps its total and whether the rows are complete;
/// the full relation stays behind the asset's `links`.
pub(super) fn asset_summary(
    files: &mut Files,
    asset: &Value,
    relations: &[(&str, &Vec<Value>)],
    status: Value,
) -> Result<BodyId, Error> {
    let share = SUMMARY_BYTES / relations.len().max(1);
    let mut out = Map::new();
    for (name, rows) in relations {
        let mut bytes = 0;
        let mut kept = Vec::new();
        for row in rows.iter() {
            let length = serde_json::to_vec(row).map_err(|_| super::INVALID)?.len() + 1;
            if kept.len() >= SUMMARY_MIN_ROWS && bytes + length > share {
                break;
            }
            if bytes + length > share * 2 {
                break;
            }
            bytes += length;
            kept.push(row.clone());
        }
        out.insert(
            (*name).into(),
            json!({"total":rows.len(),"complete":kept.len() == rows.len(),"rows":kept}),
        );
    }
    files.derived(
        "asset_summary",
        json!([
            "assets",
            "materializations",
            "coverage_records",
            "check_results",
            "recovery_holds"
        ]),
        json!({"asset":asset,"status":status,"relations":out}),
        &[],
    )
}

fn percentile(values: &mut [i64], p: f64) -> Value {
    if values.is_empty() {
        return Value::Null;
    }
    values.sort_unstable();
    let at = ((p * values.len() as f64).floor() as usize).min(values.len() - 1);
    json!(values[at])
}

fn day(ms: i64) -> Result<String, Error> {
    Ok(instant(u64::try_from(ms).map_err(|_| super::INVALID)?)?[..10].to_owned())
}

fn search_terms(name: &str) -> Vec<String> {
    let mut terms = vec![name.to_lowercase()];
    terms.extend(
        name.split(['.', '_', '-', '/', ':'])
            .filter(|t| !t.is_empty())
            .map(str::to_lowercase),
    );
    terms.sort();
    terms.dedup();
    terms
}

/// One search document: its terms and its serialized body (which repeats
/// the terms). Kept serialized, about 200 bytes a run, so 100,000 run
/// documents stay small while shards are formed.
struct Doc {
    terms: Vec<String>,
    body: Box<str>,
}

impl Doc {
    fn new(value: &Value) -> Result<Self, Error> {
        let terms = value["terms"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .map(str::to_owned)
            .collect();
        let body = serde_json::to_string(value).map_err(|_| super::INVALID)?;
        Ok(Self {
            terms,
            body: body.into_boxed_str(),
        })
    }
}

fn refine<'d>(prefix: String, docs: Vec<&'d Doc>, out: &mut Vec<(String, Vec<&'d Doc>)>) {
    if docs.len() <= SEARCH_SHARD_DOCS {
        out.push((prefix, docs));
        return;
    }
    let n = prefix.chars().count() + 1;
    let mut sub = BTreeMap::<String, Vec<&Doc>>::new();
    let mut short = Vec::new();
    for d in docs {
        let mut prefixes = BTreeSet::new();
        for t in &d.terms {
            if *t == prefix {
                short.push(d);
            }
            if t.starts_with(&prefix) && t.chars().count() >= n {
                prefixes.insert(t.chars().take(n).collect::<String>());
            }
        }
        for p in prefixes {
            sub.entry(p).or_default().push(d);
        }
    }
    short.dedup_by(|a, b| std::ptr::eq(*a, *b));
    // A term shared by more documents than a shard holds is too common to
    // index; those documents stay findable by their other terms.
    if !short.is_empty() && short.len() <= SEARCH_SHARD_DOCS {
        out.push((prefix, short));
    }
    for (p, ds) in sub {
        refine(p, ds, out);
    }
}

/// Every derived file except per-asset summaries; returns the root's
/// `derived` object.
pub(super) fn project(
    files: &mut Files,
    inputs: &mut Inputs<'_, '_>,
    id_index: Map<String, Value>,
) -> Result<Value, Error> {
    // Search over assets, tasks, exported runs, workers and automations.
    let mut docs: Vec<Doc> = Vec::new();
    for facts in inputs.assets {
        let id = facts.data["id"].as_str().unwrap_or_default();
        docs.push(Doc::new(
            &json!({"ref":asset_ref(id),"title":id,"detail":"asset","terms":search_terms(id)}),
        )?);
    }
    for task in inputs.tasks {
        let id = task["id"].as_str().unwrap_or_default();
        let inc = task["deployment"]["id"].as_str().unwrap_or_default();
        docs.push(Doc::new(
            &json!({"ref":task_ref(inc, id),"title":id,"detail":format!("task · {inc}"),
            "terms":search_terms(id)}),
        )?);
    }
    for &(si, ri) in inputs.runs {
        // Only the whole run ID is a term: generated IDs share their
        // leading words, which would put every run behind one prefix.
        let src = &inputs.srcs[si];
        let run = &src.runs[ri];
        docs.push(Doc::new(
            &json!({"ref":{"type":"run","id":run.name,"deployment":src.inc},
            "title":run.name,"detail":format!("run · {}", run.status),
            "terms":[run.name.to_lowercase()]}),
        )?);
    }
    for src in inputs.srcs {
        for w in &src.s.workers {
            let mut terms = search_terms(&w.incarnation);
            terms.extend(search_terms(&w.logical_id));
            if let Some(host) = &w.host {
                terms.extend(search_terms(host));
            }
            terms.sort();
            terms.dedup();
            docs.push(Doc::new(
                &json!({"ref":worker_ref(src.inc, &w.incarnation),"title":w.logical_id,
                "detail":format!("worker · {}", w.incarnation),"terms":terms}),
            )?);
        }
        for t in src.s.triggers.iter().filter(|t| t.kind.is_some()) {
            docs.push(Doc::new(
                &json!({"ref":{"type":"automation","id":t.key,"deployment":src.inc},
                "title":t.key,"detail":t.kind,"terms":search_terms(&t.key)}),
            )?);
        }
    }
    let mut shards = BTreeMap::<String, Vec<&Doc>>::new();
    for d in &docs {
        let prefixes: BTreeSet<String> = d
            .terms
            .iter()
            .filter(|t| t.chars().count() >= 2)
            .map(|t| t.chars().take(2).collect())
            .collect();
        for p in prefixes {
            shards.entry(p).or_default().push(d);
        }
    }
    let mut refined = Vec::new();
    for (p, ds) in shards {
        refine(p, ds, &mut refined);
    }
    refined.sort_by(|a, b| a.0.cmp(&b.0));
    let mut search_shards = Vec::new();
    for (prefix, ds) in refined {
        let reference = files.derived(
            "search",
            json!(["assets", "tasks", "runs", "workers", "automations"]),
            ds.iter()
                .map(|d| serde_json::from_str::<Value>(&d.body).map_err(|_| super::INVALID))
                .collect::<Result<Value, Error>>()?,
            &[("prefix", json!(prefix))],
        )?;
        search_shards.push(json!({"prefix":prefix,"ref":cursor(reference)}));
    }
    let search = json!({"covers":["asset","task","run","worker","automation"],"prefix_length":2,
        "shards":search_shards});
    // Asset status and facets.
    let mut status: Vec<Value> = inputs.assets.iter().map(|a| a.status.clone()).collect();
    let rank = |h: &Value| {
        SEVERITY
            .iter()
            .position(|s| *s == h.as_str().unwrap_or_default())
            .unwrap_or(SEVERITY.len())
    };
    status.sort_by(|a, b| {
        rank(&a["health"])
            .cmp(&rank(&b["health"]))
            .then_with(|| a["asset"]["id"].as_str().cmp(&b["asset"]["id"].as_str()))
    });
    let mut fields = BTreeMap::<&str, BTreeMap<String, usize>>::new();
    for s in &status {
        for (field, value) in [
            ("kind", &s["kind"]),
            ("health", &s["health"]),
            ("partitioned", &s["partitioned"]),
        ] {
            let value = match value {
                Value::String(v) => v.clone(),
                Value::Bool(v) => v.to_string(),
                _ => continue,
            };
            *fields.entry(field).or_default().entry(value).or_default() += 1;
        }
    }
    let facets = json!({"assets":cursor(files.derived("facets", json!(["assets"]),
        json!({"collection":"assets","fields":fields}), &[])?)});
    // Lineage adjacency at task and asset grain: invocation edges collapse
    // to task-to-task edges per deployment and layer.
    let mut nodes = Vec::new();
    for facts in inputs.assets {
        nodes.push(
            json!({"ref":asset_ref(facts.data["id"].as_str().unwrap_or_default()),
            "group":null,"kind":facts.data["kind"]}),
        );
    }
    for task in inputs.tasks {
        nodes.push(
            json!({"ref":task_ref(task["deployment"]["id"].as_str().unwrap_or_default(),
            task["id"].as_str().unwrap_or_default()),"group":null,"kind":"task"}),
        );
    }
    let mut edges = BTreeMap::<String, Value>::new();
    for e in &mut *inputs.lineage {
        let e = e?;
        let collapse = |r: &Value| match r["type"].as_str() {
            Some("invocation") => task_ref(
                r["deployment"].as_str().unwrap_or_default(),
                r["task"].as_str().unwrap_or_default(),
            ),
            _ => r.clone(),
        };
        let (from, to) = (collapse(&e["from"]), collapse(&e["to"]));
        let key = serde_json::to_string(&json!([from, to, e["layer"], e["evidence"]["kind"]]))
            .map_err(|_| super::INVALID)?;
        edges.entry(key).or_insert_with(|| {
            let mut edge = e.clone();
            edge["from"] = from;
            edge["to"] = to;
            if let Some(o) = edge.as_object_mut() {
                o.remove("from_commit");
                o.remove("to_commit");
            }
            edge
        });
    }
    let mut segments = Vec::new();
    for chunk in nodes.chunks(LINEAGE_NODES) {
        segments.push(json!({"nodes":chunk,"edges":[]}));
    }
    let edges: Vec<Value> = edges.into_values().collect();
    for chunk in edges.chunks(LINEAGE_EDGES) {
        segments.push(json!({"nodes":[],"edges":chunk}));
    }
    let lineage_first = files.chain(
        "derived",
        &[
            ("name", json!("lineage")),
            ("derived_from", json!(["assets", "tasks", "lineage_edges"])),
        ],
        segments.len(),
        1,
        |i| Ok(segments[i].clone()),
    )?;
    let lineage = json!({"first":cursor(lineage_first),"total":segments.len()});
    // Rollups from recorded instants only; without lifecycle records they
    // are empty rather than invented.
    let mut task_daily =
        BTreeMap::<(String, String, String), (usize, usize, usize, Vec<i64>, Vec<i64>)>::new();
    let mut worker_hourly = BTreeMap::<(i64, String, String), (i64, usize, usize)>::new();
    for (_, si, k) in inputs.attempt_order {
        let src = &inputs.srcs[*si];
        let a = &src.s.attempts[*k];
        let l = &a.lifecycle;
        let Some(started) = l.worker_started_at_ms.or(l.claimed_at_ms) else {
            continue;
        };
        let finished = l.worker_finished_at_ms.or(l.ended_at_ms);
        let failed = matches!(src.attempt_status[*k], "failed" | "unknown_effects");
        let task = &src.s.invocations[a.invocation].id.task;
        let row = task_daily
            .entry((src.inc.to_owned(), task.clone(), day(started)?))
            .or_default();
        row.0 += 1;
        row.1 += usize::from(failed);
        row.2 += usize::from(a.epoch > 1);
        if let Some(f) = finished.filter(|f| *f >= started) {
            row.3.push(f - started);
        }
        if let (Some(r), Some(c)) = (l.ready_at_ms, l.claimed_at_ms)
            && c >= r
        {
            row.4.push(c - r);
        }
        let end = finished.unwrap_or(started).max(started);
        let mut hour = started.div_euclid(3_600_000);
        loop {
            let from = hour * 3_600_000;
            let to = from + 3_600_000;
            let entry = worker_hourly
                .entry((hour, src.inc.to_owned(), a.worker.clone()))
                .or_default();
            entry.0 += end.min(to) - started.max(from);
            if hour == started.div_euclid(3_600_000) {
                entry.1 += 1;
                entry.2 += usize::from(failed);
            }
            if end <= to {
                break;
            }
            hour += 1;
        }
    }
    let task_daily: Vec<Value> = task_daily
        .into_iter()
        .map(|((inc, task, day), (n, failed, retried, mut d, mut q))| {
            json!({"task":task_ref(&inc, &task),"day":day,"attempts":n,"failed":failed,
                "retried":retried,"duration_p50_ms":percentile(&mut d, 0.5),
                "duration_p95_ms":percentile(&mut d, 0.95),
                "queue_wait_p50_ms":percentile(&mut q, 0.5),
                "queue_wait_p95_ms":percentile(&mut q, 0.95)})
        })
        .collect();
    let mut worker_rows = Vec::new();
    for ((hour, inc, worker), (busy, attempts, failed)) in worker_hourly {
        worker_rows.push(json!({"worker":worker_ref(&inc, &worker),
            "hour":instant(u64::try_from(hour * 3_600_000).map_err(|_| super::INVALID)?)?,
            "busy_slot_ms":busy,"attempts":attempts,"failed":failed}));
    }
    let mut run_daily =
        BTreeMap::<(String, String), (usize, BTreeMap<String, usize>, usize, i64)>::new();
    for &(si, ri) in inputs.runs {
        let src = &inputs.srcs[si];
        let run = &src.runs[ri];
        let Some(created) = run.created else {
            continue;
        };
        // Runs group by the automation that started them (as the run's
        // trigger names it), else ad hoc.
        let job = src
            .s
            .trigger_runs
            .get(run.name)
            .filter(|key| {
                src.s
                    .triggers
                    .iter()
                    .any(|t| &t.key == *key && t.kind.is_some())
            })
            .map_or(AD_HOC_JOB.to_owned(), Clone::clone);
        let row = run_daily.entry((job, day(created)?)).or_default();
        row.0 += 1;
        *row.1.entry(run.status.to_owned()).or_default() += 1;
        if let (Some(from), Some(to)) = (run.started, run.finished)
            && to >= from
        {
            row.2 += 1;
            row.3 += to - from;
        }
    }
    let run_daily: Vec<Value> = run_daily
        .into_iter()
        .map(|((job, day), (runs, by_status, finished, sum))| {
            json!({"job":job,"day":day,"runs":runs,"by_status":by_status,"finished":finished,
                "duration_ms_sum":sum,"queue_wait_p95_ms":null})
        })
        .collect();
    let mut rollups = Map::new();
    let mut roll = |files: &mut Files,
                    name: &str,
                    from: Value,
                    count: usize,
                    size: usize,
                    row: &mut dyn FnMut(usize) -> Result<Value, Error>|
     -> Result<(), Error> {
        let first = files.chain(
            "derived",
            &[("name", json!(name)), ("derived_from", from)],
            count,
            size,
            row,
        )?;
        rollups.insert(name.into(), json!({"first":cursor(first),"total":count}));
        Ok(())
    };
    roll(
        files,
        "task_daily",
        json!(["attempts"]),
        task_daily.len(),
        1000,
        &mut |i| Ok(task_daily[i].clone()),
    )?;
    roll(
        files,
        "run_daily",
        json!(["runs"]),
        run_daily.len(),
        1000,
        &mut |i| Ok(run_daily[i].clone()),
    )?;
    roll(
        files,
        "worker_hourly",
        json!(["attempts", "workers"]),
        worker_rows.len(),
        2000,
        &mut |i| Ok(worker_rows[i].clone()),
    )?;
    roll(
        files,
        "asset_status",
        json!([
            "assets",
            "materializations",
            "check_results",
            "recovery_holds"
        ]),
        status.len(),
        500,
        &mut |i| Ok(status[i].clone()),
    )?;
    roll(
        files,
        "open_work",
        json!(["attempts"]),
        inputs.open_work.len(),
        200,
        &mut |i| {
            let (si, k) = inputs.open_work[i];
            inputs.srcs[si].attempt_json(k)
        },
    )?;
    Ok(
        json!({"id_index":id_index,"search":search,"facets":facets,"lineage":lineage,
        "rollups":rollups}),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_failed_warn_check_is_warned_not_check_failed() {
        let check = |name: &str, outcome: &str, severity: Value| {
            json!({"type":"check_result","id":format!("check_result:{name}"),"check":name,
                "outcome":outcome,"severity":severity,"evaluated_at":"2026-12-01T00:00:00Z"})
        };
        let facts = |checks| AssetFacts {
            data: json!({"id":"sales:daily","kind":"asset","checks":["fresh","rows"],
                "partitioning":null,"producer":null}),
            partitions: Vec::new(),
            checks,
            holds: Vec::new(),
            materializations: 1,
        };
        let warned = asset_status(&facts(vec![
            check("fresh", "failed", json!("warn")),
            check("rows", "passed", json!("error")),
        ]));
        assert_eq!(warned["health"], "healthy");
        assert_eq!(
            warned["checks"],
            json!({"passed":1,"failed":0,"warned":1,"total":2})
        );
        let failed = asset_status(&facts(vec![
            check("fresh", "failed", json!("warn")),
            check("rows", "failed", Value::Null),
        ]));
        assert_eq!(failed["health"], "check_failed");
        assert_eq!(failed["reason"]["summary"], "rows");
        assert_eq!(
            failed["checks"],
            json!({"passed":0,"failed":1,"warned":1,"total":2})
        );
    }
}
