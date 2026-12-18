//! Multi-run workspace catalog (R32-M5-02 / M5-04) as the versioned
//! `rustflow.read/1` read model: canonical paged collections, point-read
//! resources and paged relations for deployments, runs, invocations,
//! attempts, workers, assets, materializations and lineage edges from up to
//! eight native sources of one workspace, each read in a single read-only
//! snapshot and sealed together in one static generation. Range-sharded ID
//! lookups are a separate, rebuildable derived index.
//!
//! IDs are the native public identities, unchanged; relationships are typed
//! refs. A ref carries `deployment` (the incarnation) where the native ID is
//! only unique within one deployment. Every file is a body a live
//! `GET /v1/...` could return; `next` cursors are opaque sealed references.
use super::*;
use flow_store::native_task::{
    CatalogWorkspaceEdge, CatalogWorkspaceReceipt, CatalogWorkspaceSource, MAX_WORKSPACE_RECEIPTS,
};
use std::collections::{BTreeMap, BTreeSet};

pub(super) const MAX_SOURCES: usize = 8;
/// Records per canonical collection or relation page.
const PAGE_ROWS: usize = 25;
/// Target rows per derived ID-index shard; equal keys never straddle shards.
const SHARD_ROWS: usize = 8;
const SELECTION: &str = "rustflow.sqlite-workspace-catalog/1";
const FORMAT_VERSION: &str = "1.0";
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

/// Map a retained native attempt state once to the public lifecycle.
fn attempt_status(native: &str, accepted: bool, succeeded: bool) -> Result<&'static str, Error> {
    Ok(match (native, accepted) {
        (_, true) if succeeded => "succeeded",
        (_, true) => "failed",
        // Failed and a retry was scheduled.
        ("retry_failed", false) => "failed",
        // The lease expired before acceptance: effects are unknown.
        ("expired", false) => "unknown_effects",
        // Held for recovery.
        ("held", false) => "blocked",
        ("dispatch", false) => "running",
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

fn asset_ref(id: &str) -> Value {
    json!({"type":"asset","id":id})
}

/// Sealed read-model files of one generation.
struct Files<'a> {
    generation: &'a str,
    pages: Pages,
}

impl Files<'_> {
    fn seal(&mut self, body: Value) -> Result<Value, Error> {
        let (bytes, reference) = catalog::encode_read_file(self.generation, body)?;
        self.pages.push((PageKind::Read, bytes, reference.clone()));
        Ok(reference)
    }

    fn resource(&mut self, data: &Value) -> Result<Value, Error> {
        self.seal(json!({"kind":"resource","data":data}))
    }

    /// Seal records as pages back to front so every `next` is a content
    /// reference; returns the first page. An empty listing is one empty page.
    fn paged(&mut self, head: Value, rows: &[Value]) -> Result<Value, Error> {
        let chunks: Vec<_> = if rows.is_empty() {
            vec![&rows[..0]]
        } else {
            rows.chunks(PAGE_ROWS).collect()
        };
        let mut next = Value::Null;
        for (number, chunk) in chunks.iter().enumerate().rev() {
            let mut body = head.clone();
            body["kind"] = json!("page");
            body["data"] = json!(chunk);
            body["page"] = json!({"number":number + 1,"size":PAGE_ROWS,"count":chunk.len(),
                "total":rows.len(),"next":next});
            next = self.seal(body)?;
        }
        Ok(next)
    }

    fn relation(
        &mut self,
        subject: &Value,
        relation: &str,
        rows: &[Value],
    ) -> Result<Value, Error> {
        self.paged(json!({"subject":subject,"relation":relation}), rows)
    }

    /// Derived ID index: rows sorted by key; equal keys stay in one shard.
    fn id_index(
        &mut self,
        collection: &str,
        mut rows: Vec<(String, Value, Value)>,
    ) -> Result<Vec<Value>, Error> {
        rows.sort_by(|a, b| (&a.0, a.1.to_string()).cmp(&(&b.0, b.1.to_string())));
        let mut shards: Vec<Vec<(String, Value, Value)>> = Vec::new();
        for row in rows {
            match shards.last_mut() {
                Some(shard)
                    if shard.len() < SHARD_ROWS || shard.last().is_some_and(|l| l.0 == row.0) =>
                {
                    shard.push(row)
                }
                _ => shards.push(vec![row]),
            }
        }
        let mut ranges = Vec::new();
        for shard in shards {
            let first = shard.first().expect("nonempty").0.clone();
            let last = shard.last().expect("nonempty").0.clone();
            let data: Vec<_> = shard
                .into_iter()
                .map(|(key, r, resource)| json!({"key":key,"ref":r,"resource":resource}))
                .collect();
            let reference = self.seal(json!({"kind":"derived","name":"id_index",
                "collection":collection,"derived_from":{"collection":collection},"data":data}))?;
            ranges.push(json!({"first":first,"last":last,"ref":reference}));
        }
        Ok(ranges)
    }
}

#[derive(Default)]
struct Asset {
    key: Option<String>,
    calendars: BTreeSet<String>,
    unpartitioned: bool,
    materializations: Vec<Value>,
}

fn lineage_edge(incarnation: &str, edge: &CatalogWorkspaceEdge) -> Result<Value, Error> {
    let identity = serde_json::to_vec(&json!([
        incarnation,
        edge.consumer_commit,
        edge.input,
        edge.upstream_commit
    ]))
    .map_err(|_| INVALID)?;
    let (layer, evidence) = match &edge.input {
        Some(parameter) => (
            "execution",
            json!({"kind":"data_input","parameter":parameter}),
        ),
        None => ("declared", json!({"kind":"predecessor"})),
    };
    Ok(json!({"type":"lineage_edge",
        "id":format!("lineage_edge:{}", identity::blob_digest(&identity)),
        "deployment":deployment_ref(incarnation),
        "from":invocation_ref(incarnation, &edge.upstream),"from_commit":edge.upstream_commit,
        "to":invocation_ref(incarnation, &edge.consumer),"to_commit":edge.consumer_commit,
        "layer":layer,"evidence":evidence}))
}

fn attempts(incarnation: &str, receipt: &CatalogWorkspaceReceipt) -> Result<Vec<Value>, Error> {
    let last = receipt.attempts.len();
    receipt
        .attempts
        .iter()
        .enumerate()
        .map(|(n, (attempt, native))| {
            let accepted = n + 1 == last;
            if accepted != (attempt == &receipt.attempt) {
                return Err(UNAVAILABLE);
            }
            Ok(json!({"type":"attempt","id":attempt,"deployment":deployment_ref(incarnation),
                "invocation":invocation_ref(incarnation, &receipt.invocation),"number":n + 1,
                "status":attempt_status(native, accepted, receipt.succeeded)?,"accepted":accepted,
                // Only the accepted attempt's fence names its worker here.
                "worker":if accepted { worker_ref(incarnation, &receipt.worker) } else { Value::Null }}))
        })
        .collect()
}

/// Pure projection of already-read sources. No store, filesystem or clock.
pub(super) fn project(
    generation: &str,
    mut sources: Vec<CatalogWorkspaceSource>,
) -> Result<Projection, Error> {
    sources.sort_by(|a, b| a.deployment.incarnation.cmp(&b.deployment.incarnation));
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
        || sources
            .iter()
            .map(|s| s.runs.iter().map(|r| r.receipts.len()).sum::<usize>())
            .sum::<usize>()
            > MAX_SOURCES * MAX_WORKSPACE_RECEIPTS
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
    let mut files = Files {
        generation,
        pages: Vec::new(),
    };
    let mut collections = BTreeMap::<&str, Vec<Value>>::new();
    let mut index = BTreeMap::<&str, Vec<(String, Value, Value)>>::new();
    let mut assets = BTreeMap::<String, Asset>::new();
    let mut cuts = Vec::new();
    for source in &sources {
        let inc = source.deployment.incarnation.as_str();
        let route = input_route(source.data_bindings)?;
        // The cut identifies native evidence, not when it was read.
        let mut evidence = serde_json::to_value(source).map_err(|_| INVALID)?;
        evidence
            .as_object_mut()
            .ok_or(INVALID)?
            .remove("captured_at_ms");
        let cut = identity::blob_digest(&serde_json::to_vec(&evidence).map_err(|_| INVALID)?);
        // Inputs keyed by run and task: runs of one source reuse task names.
        let mut inputs = BTreeMap::<(&str, &str), Vec<Value>>::new();
        for edge in &source.edges {
            let row = lineage_edge(inc, edge)?;
            inputs
                .entry((edge.consumer.run.as_str(), edge.consumer.task.as_str()))
                .or_default()
                .push(row.clone());
            collections.entry("lineage_edges").or_default().push(row);
        }
        let mut produced = BTreeMap::<(&str, &str), Vec<Value>>::new();
        for row in &source.partitions {
            let asset_id = row.asset.clone().unwrap_or_else(|| row.binding.clone());
            let accepted = source
                .runs
                .iter()
                .flat_map(|r| &r.receipts)
                .find(|r| r.invocation == row.producer && r.commit == row.commit && r.succeeded)
                .ok_or(UNAVAILABLE)?;
            let m = json!({"type":"materialization","id":row.materialization,
                "asset":asset_ref(&asset_id),"partition_key":row.partition,
                "asset_binding":row.binding,"coordinate":row.coordinate,"commit":row.commit,
                "producer":invocation_ref(inc, &row.producer),
                "attempt":attempt_ref(inc, &accepted.attempt)});
            produced
                .entry((row.producer.run.as_str(), row.producer.task.as_str()))
                .or_default()
                .push(m.clone());
            let asset = assets.entry(asset_id).or_default();
            asset.key = row.asset.clone();
            match (&row.partition, &row.calendar_contract) {
                (Some(_), Some(calendar)) => {
                    asset.calendars.insert(calendar.clone());
                }
                (None, None) => asset.unpartitioned = true,
                _ => return Err(UNAVAILABLE),
            }
            asset.materializations.push(m.clone());
            collections.entry("materializations").or_default().push(m);
        }
        let mut workers = BTreeMap::<&str, Vec<Value>>::new();
        let mut run_refs = Vec::new();
        for run in &source.runs {
            let rref = run_ref(inc, &run.run);
            let mut members = Vec::new();
            for receipt in &run.receipts {
                let id = &receipt.invocation;
                let iref = invocation_ref(inc, id);
                let tries = attempts(inc, receipt)?;
                workers
                    .entry(receipt.worker.as_str())
                    .or_default()
                    .push(tries.last().ok_or(UNAVAILABLE)?.clone());
                collections
                    .entry("attempts")
                    .or_default()
                    .extend(tries.iter().cloned());
                let key = (run.run.as_str(), id.task.as_str());
                let links = json!({
                    "attempts":files.relation(&iref, "attempts", &tries)?,
                    "inputs":files.relation(&iref, "inputs", &inputs.remove(&key).unwrap_or_default())?,
                    "materializations":files.relation(&iref, "materializations",
                        &produced.remove(&key).unwrap_or_default())?,
                });
                let data = json!({"type":"invocation","deployment":deployment_ref(inc),
                    "run":rref,"revision":id.revision,"task":id.task,
                    "status":if receipt.succeeded {"succeeded"} else {"failed"},
                    "epoch":receipt.epoch,"accepted_attempt":attempt_ref(inc, &receipt.attempt),
                    "commit":receipt.commit,"outcome_digest":receipt.outcome,
                    "input_route":route,"links":links});
                let file = files.resource(&data)?;
                index
                    .entry("invocations")
                    .or_default()
                    .push((id.task.clone(), iref.clone(), file));
                collections.entry("invocations").or_default().push(data);
                members.push(iref);
            }
            let data = json!({"type":"run","id":run.run,"deployment":deployment_ref(inc),
                "coverage":"accepted_receipts_only","counts":{"invocations":members.len()},
                "links":{"invocations":files.relation(&rref, "invocations", &members)?}});
            let file = files.resource(&data)?;
            index
                .entry("runs")
                .or_default()
                .push((run.run.clone(), rref.clone(), file));
            collections.entry("runs").or_default().push(data);
            run_refs.push(rref);
        }
        // Edges or materializations whose endpoint is not a selected receipt
        // are not silently dropped.
        if !inputs.is_empty() || !produced.is_empty() {
            return Err(UNAVAILABLE);
        }
        for (worker, tries) in workers {
            let wref = worker_ref(inc, worker);
            let data = json!({"type":"worker","id":worker,"deployment":deployment_ref(inc),
                "links":{"attempts":files.relation(&wref, "attempts", &tries)?}});
            let file = files.resource(&data)?;
            index
                .entry("workers")
                .or_default()
                .push((worker.into(), wref, file));
            collections.entry("workers").or_default().push(data);
        }
        let dref = deployment_ref(inc);
        let data = json!({"type":"deployment","id":inc,"namespace":namespace,
            "backend":source.backend,"links":{"runs":files.relation(&dref, "runs", &run_refs)?}});
        files.resource(&data)?;
        collections.entry("deployments").or_default().push(data);
        cuts.push(
            json!({"deployment":dref,"backend":source.backend,"read_cut":cut,
            "captured_at":instant(source.captured_at_ms)?,"input_route":route,
            "counts":{"runs":source.runs.len(),
                "invocations":source.runs.iter().map(|r| r.receipts.len()).sum::<usize>(),
                "materializations":source.partitions.len()}}),
        );
    }
    for (id, asset) in assets {
        // One partitioning per asset key across every source, or refuse.
        let partitioning = match (&asset.key, asset.calendars.len(), asset.unpartitioned) {
            (None, ..) => Value::Null,
            (Some(_), 0, true) => json!({"dimensions":[]}),
            (Some(_), 1, false) => json!({"dimensions":[{"name":"civil_day","kind":"civil_day",
                "calendar_contract":asset.calendars.first()}]}),
            _ => return Err(UNAVAILABLE),
        };
        let aref = asset_ref(&id);
        let data = json!({"type":"asset","id":id,"key":asset.key,"partitioning":partitioning,
            "links":{"materializations":files.relation(&aref, "materializations", &asset.materializations)?}});
        let file = files.resource(&data)?;
        index
            .entry("assets")
            .or_default()
            .push((id.clone(), aref, file));
        collections.entry("assets").or_default().push(data);
    }
    let pinned = cuts
        .iter()
        .map(|cut| json!({"deployment":cut["deployment"]["id"],"read_cut":cut["read_cut"]}))
        .collect::<Vec<_>>();
    let selection =
        serde_json::to_vec(&json!({"selection":SELECTION,"namespace":namespace,"sources":pinned}))
            .map_err(|_| INVALID)?;
    let digest = identity::blob_digest(&selection);
    let mut listed = serde_json::Map::new();
    for name in [
        "deployments",
        "runs",
        "invocations",
        "attempts",
        "workers",
        "assets",
        "materializations",
        "lineage_edges",
    ] {
        let mut rows = collections.remove(name).unwrap_or_default();
        if name == "materializations" || name == "lineage_edges" {
            rows.sort_by(|a, b| a["id"].as_str().cmp(&b["id"].as_str()));
        }
        let total = rows.len();
        let first = files.paged(json!({"collection":name}), &rows)?;
        listed.insert(name.into(), json!({"first":first,"total":total}));
    }
    let mut derived = serde_json::Map::new();
    for name in ["runs", "invocations", "assets", "workers"] {
        let rows = index.remove(name).unwrap_or_default();
        derived.insert(name.into(), json!(files.id_index(name, rows)?));
    }
    let captured_at = sources
        .iter()
        .map(|s| s.captured_at_ms)
        .min()
        .ok_or(UNAVAILABLE)?;
    let root = json!({"schema":catalog::READ_SCHEMA,"generation":generation,"kind":"resource",
        "data":{"type":"export","id":generation,
            "format":{"name":"rustflow.read","version":FORMAT_VERSION},
            "namespace":namespace,"captured_at":instant(captured_at)?,
            "cut":{"kind":"selected_native_sha256","digest":digest,"sources":cuts},
            "coverage":{"accepted_receipts":"complete","unaccepted_work":"not_evaluated",
                "recovery_holds":"not_evaluated","checks":"not_evaluated","schemas":"not_evaluated",
                "archives":"not_evaluated","observations":"not_evaluated",
                "cross_source_order":"not_claimed","input_reads":"not_proven"},
            "collections":listed,"derived":{"id_index":derived}}});
    Ok(Projection {
        pages: files.pages,
        manifests: Vec::new(),
        root,
    })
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

/// Seal already-read sources (SQLite or PostgreSQL) as one generation.
#[cfg(target_os = "linux")]
pub(super) fn publish(
    destination: &Path,
    sources: Vec<CatalogWorkspaceSource>,
) -> Result<Value, Error> {
    let generation = new_generation()?;
    let projection = project(&generation, sources)?;
    let reply = json!({"generation":generation,"schema":catalog::READ_SCHEMA,
        "cut":projection.root["data"]["cut"]["digest"],
        "sources":projection.root["data"]["cut"]["sources"].as_array().map_or(0, Vec::len)});
    publish_projection(destination, &generation, projection, None)?;
    Ok(reply)
}

#[cfg(test)]
mod tests;
