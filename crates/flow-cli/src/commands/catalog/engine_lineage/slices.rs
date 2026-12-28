//! Partitioned assets in the run events (R32-M4-01, PT-10): the selection a
//! RustFlow run pinned (`rflow_partitions` on its DAG run), the input
//! slices an invocation pinned (one input dataset per asset, with
//! `rflow_slices` at level `pinned`) and the records an accepted success
//! wrote (one output dataset per partitioned asset, with `rflow_slices` at
//! level `accepted`: each slice's value or accepted empty evidence and its
//! check verdicts). Pins are what was delivered; nothing here says what
//! the body read. A whole (unpartitioned) record keeps its own dataset
//! with `rflow_materialization`.
//!
//! At most [`MAX_LISTED_SLICES`] slices are listed; above that the facet
//! gives the count, the first and last key and a digest of the full list,
//! so an event stays bounded however wide the selection is.
use super::{ASSERTIONS, OUTPUT_STATISTICS, standard};
use flow_model::identity;
use flow_store_api::read::Snapshot;
use serde_json::{Value, json};
use std::collections::BTreeMap;

/// `schemas/openlineage/RflowPartitionsRunFacet-1-0-0.json`.
pub(crate) const RFLOW_PARTITIONS: &str =
    "urn:rustflow:openlineage:facet:rflow_partitions:1-0-0#/$defs/RflowPartitionsRunFacet";
/// `schemas/openlineage/RflowSlicesDatasetFacet-1-0-0.json`.
pub(crate) const RFLOW_SLICES: &str =
    "urn:rustflow:openlineage:facet:rflow_slices:1-0-0#/$defs/RflowSlicesDatasetFacet";
/// Most slices one `rflow_slices` facet lists.
pub(crate) const MAX_LISTED_SLICES: usize = 64;

/// The `rflow_slices` body of `level` over `asset`, with `slices` (by
/// key) listed or, above [`MAX_LISTED_SLICES`], summarized.
pub(super) fn slices_facet(
    snapshot: &Snapshot,
    level: &str,
    asset: &str,
    slices: Vec<Value>,
) -> Value {
    let mut body = json!({"level":level,"asset":asset});
    if let Some(binding) = snapshot.asset_partition(asset) {
        body["domain"] = json!(binding.domain);
    }
    body["count"] = json!(slices.len());
    if slices.len() <= MAX_LISTED_SLICES {
        body["slices"] = json!(slices);
    } else {
        let key = |s: &Value| s["partition"].as_str().unwrap_or_default().to_owned();
        body["first"] = json!(slices.first().map(key));
        body["last"] = json!(slices.last().map(key));
        let full = serde_json::to_vec(&slices).unwrap_or_default();
        body["digest"] = json!(identity::blob_digest(&full));
    }
    standard(RFLOW_SLICES, body)
}

/// The `rflow_partitions` facet of `run`: its pinned selections. `None`
/// for a run that pins none.
pub(super) fn partitions_facet(snapshot: &Snapshot, run: &str) -> Option<Value> {
    let selections = snapshot.run_partitions_of(run);
    if selections.is_empty() {
        return None;
    }
    let selections: Vec<Value> = selections
        .iter()
        .map(|p| {
            let mut s = json!({"domain":p.domain,"revision":p.revision,
                "selection":serde_json::from_str::<Value>(&p.selection).unwrap_or(Value::Null),
                "count":p.count});
            if let Some(d) = snapshot.partition_domain(&p.domain) {
                s["kind"] = json!(d.kind.as_str());
            }
            s
        })
        .collect();
    Some(standard(
        RFLOW_PARTITIONS,
        json!({"level":"pinned","selections":selections}),
    ))
}

/// One input dataset per asset `task` of `run` pinned slices of, by asset.
pub(super) fn pinned_inputs(
    snapshot: &Snapshot,
    namespace: &str,
    run: &str,
    task: &str,
) -> Vec<Value> {
    let mut by_asset: BTreeMap<&str, Vec<Value>> = BTreeMap::new();
    for pin in snapshot.asset_inputs_of(run, task) {
        let key = (!pin.partition_key.is_empty()).then_some(pin.partition_key.as_str());
        let mut slice = json!({"parameter":pin.parameter,"state":pin.state.as_str()});
        if let Some(key) = key {
            slice["partition"] = json!(key);
        }
        if let Some(commit) = &pin.commit {
            slice["materialization"] = json!(flow_engine::assets::materialization_id(
                &snapshot.deployment.namespace,
                commit,
                &pin.asset,
                key
            ));
            slice["commit"] = json!(commit);
        }
        if let Some(source) = &pin.source_run {
            slice["sourceRun"] = json!(source);
        }
        by_asset.entry(&pin.asset).or_default().push(slice);
    }
    by_asset
        .into_iter()
        .map(|(asset, mut slices)| {
            slices.sort_by(|a, b| {
                (a["partition"].as_str(), a["parameter"].as_str())
                    .cmp(&(b["partition"].as_str(), b["parameter"].as_str()))
            });
            json!({"namespace":namespace,"name":asset,
                "facets":{"rflow_slices":slices_facet(snapshot, "pinned", asset, slices)}})
        })
        .collect()
}

/// One output dataset per partitioned asset `commit` wrote records of, by
/// asset: every slice, a value or accepted empty evidence, with its
/// verdicts; `outputStatistics.size` sums the values. Each check evaluated
/// over a slice is one standard assertion, successful when it passed on
/// every slice it was evaluated over.
pub(super) fn accepted_outputs(snapshot: &Snapshot, namespace: &str, commit: &str) -> Vec<Value> {
    use flow_store_api::CheckVerdict;
    use flow_store_api::partitions::Coverage;
    let mut by_asset: BTreeMap<&str, Vec<&flow_store_api::MaterializationRow>> = BTreeMap::new();
    for m in snapshot
        .materializations
        .iter()
        .filter(|m| m.commit == commit && m.partition.is_some())
    {
        by_asset.entry(&m.asset).or_default().push(m);
    }
    by_asset
        .into_iter()
        .map(|(asset, mut records)| {
            records.sort_by(|a, b| a.partition.cmp(&b.partition));
            let mut size = 0;
            // Check name to (severity, passed on every evaluated slice).
            let mut assertions: BTreeMap<&str, (&str, bool)> = BTreeMap::new();
            let slices: Vec<Value> = records
                .iter()
                .map(|m| {
                    let checks: Vec<&flow_store_api::CheckResultRow> = snapshot
                        .check_results
                        .iter()
                        .filter(|c| {
                            c.commit == m.commit && c.asset == m.asset && c.partition == m.partition
                        })
                        .collect();
                    for c in checks.iter().filter(|c| c.verdict.evaluated()) {
                        let entry = assertions
                            .entry(&c.check)
                            .or_insert((c.severity.as_str(), true));
                        entry.1 &= c.verdict == CheckVerdict::Pass;
                    }
                    let mut slice = json!({"partition":m.partition,
                        "state":m.coverage.as_str(),
                        "materialization":flow_engine::assets::materialization_id(
                            &snapshot.deployment.namespace, &m.commit, &m.asset,
                            m.partition.as_deref())});
                    if m.coverage == Coverage::Value {
                        size += m.size;
                        slice["slot"] = json!(m.slot);
                        slice["version"] = json!(snapshot.versions.id(&m.digest));
                    }
                    slice["checks"] = checks
                        .iter()
                        .map(|c| {
                            json!({"name":c.check,"severity":c.severity.as_str(),
                                "verdict":c.verdict.as_str()})
                        })
                        .collect();
                    slice
                })
                .collect();
            let mut facets =
                json!({"rflow_slices":slices_facet(snapshot, "accepted", asset, slices)});
            if !assertions.is_empty() {
                let assertions: Vec<Value> = assertions
                    .into_iter()
                    .map(|(check, (severity, success))| {
                        json!({"assertion":check,"success":success,"severity":severity})
                    })
                    .collect();
                facets["dataQualityAssertions"] =
                    standard(ASSERTIONS, json!({"assertions":assertions}));
            }
            json!({"namespace":namespace,"name":asset,"facets":facets,
                "outputFacets":{"outputStatistics":standard(OUTPUT_STATISTICS, json!({"size":size}))}})
        })
        .collect()
}
