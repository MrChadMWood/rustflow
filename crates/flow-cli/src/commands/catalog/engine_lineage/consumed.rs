//! Consumer ports in the attempt events (CAP-06): the versions a consumer
//! generation was given at an invocation's first admission, one input
//! dataset per consumed asset with `rflow_consumed`: each version's
//! materialization, commit and where it stands for the consumer (admitted,
//! confirmed, skipped or void). Like pins, they are what was delivered,
//! never what the body read.
//!
//! At most [`MAX_LISTED_SLICES`] versions are listed; above that the facet
//! gives the count, the first and last commit and a digest of the full list.
use super::slices::MAX_LISTED_SLICES;
use super::standard;
use flow_model::identity;
use flow_store_api::read::Snapshot;
use serde_json::{Value, json};
use std::collections::BTreeMap;

/// `schemas/openlineage/RflowConsumedDatasetFacet-1-0-0.json`.
pub(crate) const RFLOW_CONSUMED: &str =
    "urn:rustflow:openlineage:facet:rflow_consumed:1-0-0#/$defs/RflowConsumedDatasetFacet";

/// Add the consumed versions of `task` in `run` to `inputs`: onto the
/// asset's dataset when its pins already name it, else as a new one.
pub(super) fn add_consumed(
    snapshot: &Snapshot,
    namespace: &str,
    run: &str,
    task: &str,
    inputs: &mut Vec<Value>,
) {
    let mut by_asset: BTreeMap<(&str, &str, i64), Vec<Value>> = BTreeMap::new();
    for a in snapshot
        .capture
        .applications
        .iter()
        .filter(|a| a.run.as_deref() == Some(run) && a.task.as_deref() == Some(task))
    {
        let mut version = json!({"commit":a.commit,"state":a.state.as_str(),
            "materialization":flow_engine::assets::materialization_id(
                &snapshot.deployment.namespace, &a.commit, &a.asset, a.partition.as_deref())});
        if let Some(partition) = &a.partition {
            version["partition"] = json!(partition);
        }
        if let Some(reason) = &a.reason {
            version["reason"] = json!(reason);
        }
        by_asset
            .entry((&a.asset, &a.consumer, a.generation))
            .or_default()
            .push(version);
    }
    for ((asset, consumer, generation), versions) in by_asset {
        let mut body = json!({"level":"pinned","consumer":consumer,"generation":generation,
            "count":versions.len()});
        if versions.len() <= MAX_LISTED_SLICES {
            body["versions"] = json!(versions);
        } else {
            let commit = |v: &Value| v["commit"].clone();
            body["first"] = versions.first().map(commit).unwrap_or_default();
            body["last"] = versions.last().map(commit).unwrap_or_default();
            let full = serde_json::to_vec(&versions).unwrap_or_default();
            body["digest"] = json!(identity::blob_digest(&full));
        }
        let facet = standard(RFLOW_CONSUMED, body);
        match inputs
            .iter_mut()
            .find(|d| d["namespace"] == namespace && d["name"] == asset)
        {
            Some(dataset) => dataset["facets"]["rflow_consumed"] = facet,
            None => inputs.push(json!({"namespace":namespace,"name":asset,
                "facets":{"rflow_consumed":facet}})),
        }
    }
}
