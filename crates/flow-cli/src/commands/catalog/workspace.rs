//! Multi-run workspace catalog (R32-M5-02 / M5-04): run, task and asset
//! indexes, partition rows and attributed multi-hop lineage from up to eight
//! dedicated native SQLite sources of one workspace, each read in a single
//! read-only snapshot and sealed together in one static generation.
//!
//! Entity identity is namespaced by deployment incarnation: every stock local
//! database reuses the same run IDs, so `run/<incarnation>/<run>` and
//! `task/<incarnation>/<run>/<task>` cannot collide across sources. Assets keep
//! their workspace key (`asset/<key>`), or the exact native binding
//! (`binding/<binding>`) where the route retained no human key.
use super::*;
use flow_store::native_task::{CatalogWorkspaceSource, MAX_WORKSPACE_RECEIPTS};
use std::collections::BTreeMap;

pub(super) const MAX_SOURCES: usize = 8;
/// Index rows per sealed shard. Small shards keep one lookup to one GET.
const SHARD_ROWS: usize = 8;
/// Root ranges per collection, matching the static reader's bound.
const MAX_SHARDS: usize = 32;
const MAX_DETAIL_ROWS: usize = 64;
const SELECTION: &str = "rustflow.sqlite-workspace-catalog/1";
/// Versioned read model of the canonical resources (detail pages). Any
/// change to a resource's fields or meaning takes a new version.
pub(super) const READ_MODEL: &str = "rustflow.workspace-catalog/1";
const RUN_SCHEMA: &str = "rustflow.workspace.run/1";
const TASK_SCHEMA: &str = "rustflow.workspace.task/1";
const ASSET_SCHEMA: &str = "rustflow.workspace.asset/1";
/// Integers are JSON numbers within the interoperable (IEEE double) range.
const MAX_SAFE_INTEGER: i64 = (1 << 53) - 1;

/// Native attempt states as kebab-case enum values; the accepted attempt is
/// `accepted-succeeded` or `accepted-failed`.
fn attempt_status(status: &str) -> Result<String, Error> {
    let value = match status {
        "accepted success" => "accepted-succeeded".to_owned(),
        "accepted failure" => "accepted-failed".to_owned(),
        other => other.replace('_', "-"),
    };
    if value.is_empty()
        || value.len() > 32
        || !value.bytes().all(|b| b.is_ascii_lowercase() || b == b'-')
    {
        return Err(UNAVAILABLE);
    }
    Ok(value)
}

/// A retained partition key as a structured value with explicit units.
fn partition(key: Option<&str>, keyed: bool) -> Result<Value, Error> {
    Ok(match key {
        None if keyed => json!({"kind":"whole-asset"}),
        None => json!({"kind":"not-retained"}),
        Some(key) => {
            let day = key
                .strip_prefix("civil-day:")
                .and_then(|n| n.parse::<i64>().ok())
                .filter(|n| n.abs() <= MAX_SAFE_INTEGER)
                .ok_or(UNAVAILABLE)?;
            json!({"kind":"civil-day","day_start_local_seconds":day})
        }
    })
}
const INVALID: Error = Error("INVALID_CATALOG_PAGE");
const UNAVAILABLE: Error = Error("CATALOG_SELECTION_UNAVAILABLE");

fn entity(id: String) -> Result<String, Error> {
    let valid = !id.is_empty()
        && id.len() <= 160
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_.:/-".contains(&b));
    if valid { Ok(id) } else { Err(UNAVAILABLE) }
}

fn run_id(incarnation: &str, run: &str) -> Result<String, Error> {
    entity(format!("run/{incarnation}/{run}"))
}

fn task_id(incarnation: &str, run: &str, task: &str) -> Result<String, Error> {
    entity(format!("task/{incarnation}/{run}/{task}"))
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
    publish_projection(destination, &generation, projection, None)
}

#[derive(Default)]
struct Asset {
    key: Option<String>,
    binding: Option<String>,
    materializations: Vec<Value>,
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
        // Unnamed predecessor edges only come from, and only appear with,
        // the retained-predecessor route.
        || sources.iter().any(|s| {
            s.edges.iter().any(|e| {
                e.input.is_none() != (s.data_bindings == "retained-predecessors")
            })
        })
    {
        return Err(UNAVAILABLE);
    }
    let mut pages = Vec::new();
    let mut runs = BTreeMap::new();
    let mut tasks = BTreeMap::new();
    let mut assets = BTreeMap::<String, Asset>::new();
    let mut cuts = Vec::new();
    for source in &sources {
        let incarnation = &source.deployment.incarnation;
        // The cut identifies native evidence, not when it was read.
        let mut evidence = serde_json::to_value(source).map_err(|_| INVALID)?;
        evidence
            .as_object_mut()
            .ok_or(INVALID)?
            .remove("captured_at");
        let bytes = serde_json::to_vec(&evidence).map_err(|_| INVALID)?;
        let cut = identity::blob_digest(&bytes);
        let deployment = json!({"namespace":source.deployment.namespace,"incarnation":incarnation});
        // Keyed by run and task: runs of one source reuse task names.
        let mut inputs_by_task = BTreeMap::<(&str, &str), Vec<Value>>::new();
        for edge in &source.edges {
            // A named binding is a DATA input; a bare retained predecessor
            // does not say whether it was a DATA input or ordering only.
            let kind = if edge.input.is_some() {
                "data-input"
            } else {
                "predecessor"
            };
            inputs_by_task
                .entry((edge.consumer.run.as_str(), edge.consumer.task.as_str()))
                .or_default()
                .push(json!({
                    "kind":kind,"name":edge.input,
                    "upstream":task_id(incarnation, &edge.upstream.run, &edge.upstream.task)?,
                    "upstream_commit":edge.upstream_commit,
                }));
        }
        for run in &source.runs {
            let id = run_id(incarnation, &run.run)?;
            let mut members = Vec::new();
            for receipt in &run.receipts {
                let invocation = &receipt.invocation;
                let task = task_id(incarnation, &run.run, &invocation.task)?;
                members.push(task.clone());
                let inputs = inputs_by_task
                    .remove(&(run.run.as_str(), invocation.task.as_str()))
                    .unwrap_or_default();
                let epoch = Some(receipt.epoch)
                    .filter(|e| (0..=MAX_SAFE_INTEGER).contains(e))
                    .ok_or(UNAVAILABLE)?;
                if receipt.attempts.len() > MAX_DETAIL_ROWS || inputs.len() > MAX_DETAIL_ROWS {
                    return Err(UNAVAILABLE);
                }
                let attempts = receipt
                    .attempts
                    .iter()
                    .map(|(attempt, status)| {
                        Ok(json!({"attempt":attempt,"status":attempt_status(status)?}))
                    })
                    .collect::<Result<Vec<_>, Error>>()?;
                let detail = json!({
                    "schema":TASK_SCHEMA,"type":"task","id":task,"deployment":deployment,
                    "run":invocation.run,"revision":invocation.revision,"task":invocation.task,
                    "receipt":{"attempt":receipt.attempt,"epoch":epoch,"commit":receipt.commit,
                        "outcome":if receipt.succeeded {"succeeded"} else {"failed"},
                        "outcome_digest":receipt.outcome},
                    "attempts":attempts,
                    "inputs":inputs,"inputs_retained_by":source.data_bindings,
                    "links":{"self":task,"run":id},
                });
                let reference = seal(&mut pages, generation, PageKind::TaskDetail, detail)?;
                tasks.insert(task, json!({"label":invocation.task,"detail":reference}));
            }
            if members.len() > MAX_DETAIL_ROWS {
                return Err(UNAVAILABLE);
            }
            let detail = json!({
                "schema":RUN_SCHEMA,"type":"run","id":id,"deployment":deployment,"run":run.run,
                "coverage":"accepted-receipts-only",
                "links":{"self":id,"tasks":members},
            });
            let reference = seal(&mut pages, generation, PageKind::RunDetail, detail)?;
            runs.insert(id, json!({"label":run.run,"detail":reference}));
        }
        // Edges whose consumer is not a selected receipt are not dropped.
        if !inputs_by_task.is_empty() {
            return Err(UNAVAILABLE);
        }
        for row in &source.partitions {
            let id = match &row.asset {
                Some(asset) => entity(format!("asset/{asset}"))?,
                None => entity(format!("binding/{}", row.binding))?,
            };
            let asset = assets.entry(id).or_insert_with(|| Asset {
                key: row.asset.clone(),
                binding: row.asset.is_none().then(|| row.binding.clone()),
                ..Asset::default()
            });
            asset.materializations.push(json!({
                "materialization":row.materialization,
                "partition":partition(row.partition.as_deref(), row.asset.is_some())?,
                "asset_binding":row.binding,"coordinate":row.coordinate,"commit":row.commit,
                "producer":task_id(incarnation, &row.producer.run, &row.producer.task)?,
            }));
        }
        cuts.push(
            json!({"incarnation":incarnation,"read_cut":&cut["sha256:".len()..],
            "captured_at":source.captured_at,"runs":source.runs.len(),
            "receipts":source.runs.iter().map(|r| r.receipts.len()).sum::<usize>(),
            "materializations":source.partitions.len(),"data_bindings":source.data_bindings}),
        );
    }
    let mut asset_rows = BTreeMap::new();
    for (id, asset) in assets {
        if asset.materializations.len() > MAX_DETAIL_ROWS {
            return Err(UNAVAILABLE);
        }
        let label = asset.key.clone().unwrap_or_else(|| id.clone());
        let detail = json!({
            "schema":ASSET_SCHEMA,"type":"asset","id":id,"asset_key":asset.key,
            "asset_binding":asset.binding,"materializations":asset.materializations,
            "links":{"self":id},
        });
        let reference = seal(&mut pages, generation, PageKind::AssetDetail, detail)?;
        asset_rows.insert(id, json!({"label":label,"detail":reference}));
    }
    let pinned = cuts
        .iter()
        .map(|cut| json!([cut["incarnation"], cut["read_cut"]]))
        .collect::<Vec<_>>();
    let selection =
        serde_json::to_vec(&json!([SELECTION, namespace, pinned])).map_err(|_| INVALID)?;
    let digest = identity::blob_digest(&selection);
    let run_ranges = shards(&mut pages, generation, PageKind::RunIndex, runs)?;
    let task_ranges = shards(&mut pages, generation, PageKind::TaskIndex, tasks)?;
    let asset_ranges = shards(&mut pages, generation, PageKind::AssetIndex, asset_rows)?;
    let captured_at = sources
        .iter()
        .map(|s| s.captured_at)
        .min()
        .ok_or(UNAVAILABLE)?;
    let root = json!({"format":FORMAT,"mode":"export","generation":generation,
        "native":{"workspace":namespace,"incarnation":"multi-source","read_cut":&digest["sha256:".len()..],
            "cut_kind":"selected-native-sha256"},
        "freshness":{"captured_at":captured_at,"stale_after_seconds":null},
        "coverage":{"native":"partial","archive":"unknown","observed":"unknown",
            "archive_watermark":null,"observed_watermark":null,
            "note":format!("Every accepted run of {} native source(s), each read in one read-only snapshot and pinned below. No ordering or join across sources is claimed. Asset materializations are accepted native materializations; task inputs are DATA bindings or predecessors retained by the route, not proof of reads. Unaccepted work, holds, checks, schemas and archives are not evaluated.", sources.len())},
        "observation":null,"archives":[],
        "indexes":{"asset":asset_ranges,"run":run_ranges,"observed":[],"task":task_ranges},
        "read_model":READ_MODEL,"workspace_sources":cuts});
    Ok(Projection {
        pages,
        manifests: Vec::new(),
        root,
    })
}

fn shards(
    pages: &mut Pages,
    generation: &str,
    kind: PageKind,
    rows: BTreeMap<String, Value>,
) -> Result<Vec<Value>, Error> {
    let rows = rows
        .into_iter()
        .map(|(id, mut row)| {
            row["id"] = json!(id);
            row
        })
        .collect::<Vec<_>>();
    if rows.len() > SHARD_ROWS * MAX_SHARDS {
        return Err(UNAVAILABLE);
    }
    let mut ranges_out = Vec::new();
    for chunk in rows.chunks(SHARD_ROWS) {
        ranges_out.extend(ranges(pages, generation, kind, chunk.to_vec())?);
    }
    Ok(ranges_out)
}

#[cfg(test)]
mod tests;
