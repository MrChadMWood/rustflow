//! Declared physical datasets (decision D8): an asset whose declaration
//! names its physical dataset (`asset(..., dataset={"namespace": ...,
//! "name": ...})`) is that dataset in every event of a plan revision that
//! declares it.
//!
//! Without a declaration an asset is the dataset named by its key in the
//! deployment's job namespace `rflow://ID`. With one, each reference to it,
//! as a run or declared event's input or output, as a DatasetEvent and as
//! a column-lineage source, carries the declared namespace and name
//! instead, so the asset joins the lineage of every other producer and
//! consumer of the same bucket, key or table. Each renamed dataset (not a
//! column-lineage reference, which has no facets) also carries the standard
//! `symlinks` facet with one identifier, the asset key in `rflow://ID`, of
//! type [`SYMLINK_TYPE`], so a consumer can still find the RustFlow asset.
//!
//! The declared identity is the primary one and the asset key the symlink,
//! not the reverse, because OpenLineage identifies a dataset by where it
//! physically is (its namespace names the storage, its name the location
//! in it) and keeps other names of the same data, such as a catalog table
//! over a path, in `symlinks`. The exporter's `rflow://ID` asset identity is
//! such a logical name: it stays the primary identity of an asset that
//! declares no dataset.
//!
//! The mapping is per plan revision, as the declaration is: a run's events
//! follow its own revision, and a later revision that drops or changes the
//! dataset changes only its own runs' events.
use super::standard;
use flow_engine::PlanSpec;
use flow_engine::structure::PhysicalDataset;
use serde_json::{Value, json};
use std::collections::BTreeMap;

/// The standard facet naming other identities of a dataset.
const SYMLINKS: &str = "https://openlineage.io/spec/facets/1-0-1/SymlinksDatasetFacet.json#/$defs/SymlinksDatasetFacet";
/// The `type` of the symlink naming the RustFlow asset.
pub(crate) const SYMLINK_TYPE: &str = "RFLOW_ASSET";

/// Asset key to the physical dataset one plan revision declares for it.
pub(crate) type Physical<'a> = BTreeMap<&'a str, &'a PhysicalDataset>;

/// The declared physical datasets of `plan`.
pub(crate) fn of(plan: &PlanSpec) -> Physical<'_> {
    plan.structure
        .assets
        .iter()
        .filter_map(|(key, asset)| Some((key.as_str(), asset.dataset.as_ref()?)))
        .collect()
}

/// Name every reference of `event` to an asset of `physical` (a dataset in
/// `assets`, the assets namespace, named by the asset key) by its declared
/// dataset instead.
pub(crate) fn rename(event: &mut Value, assets: &str, physical: &Physical<'_>) {
    if physical.is_empty() {
        return;
    }
    for list in ["inputs", "outputs"] {
        if let Some(datasets) = event.get_mut(list).and_then(Value::as_array_mut) {
            for dataset in datasets {
                dataset_reference(dataset, assets, physical);
            }
        }
    }
    if let Some(dataset) = event.get_mut("dataset") {
        dataset_reference(dataset, assets, physical);
    }
}

/// One dataset of an event: its own identity, and the sources of its
/// column lineage.
fn dataset_reference(dataset: &mut Value, assets: &str, physical: &Physical<'_>) {
    if let Some(key) = renamed(dataset, assets, physical) {
        dataset["facets"]["symlinks"] = standard(
            SYMLINKS,
            json!({"identifiers":[{"namespace":assets,"name":key,"type":SYMLINK_TYPE}]}),
        );
    }
    let Some(lineage) = dataset
        .get_mut("facets")
        .and_then(|facets| facets.get_mut("columnLineage"))
    else {
        return;
    };
    if let Some(sources) = lineage.get_mut("dataset").and_then(Value::as_array_mut) {
        for source in sources {
            renamed(source, assets, physical);
        }
    }
    if let Some(fields) = lineage.get_mut("fields").and_then(Value::as_object_mut) {
        for field in fields.values_mut() {
            if let Some(sources) = field.get_mut("inputFields").and_then(Value::as_array_mut) {
                for source in sources {
                    renamed(source, assets, physical);
                }
            }
        }
    }
}

/// Rename one `{namespace, name}` reference when it is a declared asset;
/// the asset key it had, if it was renamed.
fn renamed(reference: &mut Value, assets: &str, physical: &Physical<'_>) -> Option<String> {
    if reference.get("namespace").and_then(Value::as_str) != Some(assets) {
        return None;
    }
    let key = reference.get("name").and_then(Value::as_str)?.to_owned();
    let dataset = physical.get(key.as_str())?;
    reference["namespace"] = json!(dataset.namespace);
    reference["name"] = json!(dataset.name);
    Some(key)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn physical(dataset: &PhysicalDataset) -> Physical<'_> {
        BTreeMap::from([("lake:orders", dataset)])
    }

    #[test]
    fn a_declared_asset_is_renamed_everywhere_and_keeps_its_key_as_a_symlink() {
        let dataset = PhysicalDataset {
            namespace: "s3://lake".into(),
            name: "orders/part-0.json".into(),
        };
        let mut event = json!({
            "inputs":[{"namespace":"rflow://n","name":"lake:orders"},
                      {"namespace":"rflow-value://n","name":"lake:orders"}],
            "outputs":[{"namespace":"rflow://n","name":"lake:totals","facets":{"columnLineage":
                {"fields":{},"dataset":[{"namespace":"rflow://n","name":"lake:orders",
                    "field":"id"}]}}}]});
        rename(&mut event, "rflow://n", &physical(&dataset));
        assert_eq!(event["inputs"][0]["namespace"], "s3://lake");
        assert_eq!(event["inputs"][0]["name"], "orders/part-0.json");
        assert_eq!(
            event["inputs"][0]["facets"]["symlinks"]["identifiers"],
            json!([{"namespace":"rflow://n","name":"lake:orders","type":"RFLOW_ASSET"}])
        );
        // A value dataset of the same name is another dataset.
        assert_eq!(
            event["inputs"][1],
            json!({"namespace":"rflow-value://n","name":"lake:orders"})
        );
        // An undeclared asset keeps its key; its lineage source is renamed.
        let totals = &event["outputs"][0];
        assert_eq!(totals["name"], "lake:totals");
        assert!(totals["facets"]["symlinks"].is_null());
        assert_eq!(
            totals["facets"]["columnLineage"]["dataset"][0],
            json!({"namespace":"s3://lake","name":"orders/part-0.json","field":"id"})
        );
        let mut static_event = json!({"dataset":{"namespace":"rflow://n","name":"lake:orders",
            "facets":{"rflow_asset":{}}}});
        rename(&mut static_event, "rflow://n", &physical(&dataset));
        assert_eq!(static_event["dataset"]["name"], "orders/part-0.json");
        assert_eq!(
            static_event["dataset"]["facets"]
                .as_object()
                .map(|f| f.keys().cloned().collect::<Vec<_>>()),
            Some(vec!["rflow_asset".to_owned(), "symlinks".to_owned()])
        );
        assert!(static_event.get("inputs").is_none());
    }

    #[test]
    fn nothing_changes_without_a_declaration() {
        let event = json!({"outputs":[{"namespace":"rflow://n","name":"lake:orders"}]});
        let mut same = event.clone();
        rename(&mut same, "rflow://n", &Physical::new());
        assert_eq!(same, event);
        let dataset = PhysicalDataset {
            namespace: "s3://lake".into(),
            name: "x".into(),
        };
        let mut other = json!({"outputs":[{"namespace":"rflow://n","name":"lake:other"}]});
        rename(&mut other, "rflow://n", &physical(&dataset));
        assert_eq!(
            other,
            json!({"outputs":[{"namespace":"rflow://n","name":"lake:other"}]})
        );
    }
}
