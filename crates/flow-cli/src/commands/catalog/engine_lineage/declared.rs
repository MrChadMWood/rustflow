//! Bound assets as standard OpenLineage 2-0-2 `DatasetEvent`s (R32-G07).
//!
//! An asset is the dataset named by its key in the deployment's job
//! namespace `rflow://ID` ([`super::Namespace::jobs`]). For each plan
//! revision a selected run ran, every bound asset whose declaration says what
//! it is or who owns it gets one `DatasetEvent` at the revision's first run
//! creation in the selection, with the standard `documentation`, `ownership`
//! and `tags` dataset facets for the fields it declares and the RustFlow
//! `rflow_asset` facet (`level: declared`). An asset that declares none of
//! them gets no event, so an omitted field is absent.
//!
//! [`asset_event`] is the one builder of a per-asset `DatasetEvent`: further
//! asset facets are added to the map it takes, not emitted as a second event.
use super::{PRODUCER, Pending, standard, time};
use flow_engine::structure::AssetStructure;
use flow_store_api::read::Snapshot;
use serde_json::{Map, Value, json};
use std::collections::BTreeMap;

const SCHEMA: &str = "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/DatasetEvent";
const DOCUMENTATION: &str = "https://openlineage.io/spec/facets/1-1-0/DocumentationDatasetFacet.json#/$defs/DocumentationDatasetFacet";
const OWNERSHIP: &str = "https://openlineage.io/spec/facets/1-0-1/OwnershipDatasetFacet.json#/$defs/OwnershipDatasetFacet";
const TAGS: &str =
    "https://openlineage.io/spec/facets/1-0-0/TagsDatasetFacet.json#/$defs/TagsDatasetFacet";
/// `schemas/openlineage/RflowAssetDatasetFacet-1-0-0.json`.
pub(crate) const RFLOW_ASSET: &str =
    "urn:rustflow:openlineage:facet:rflow_asset:1-0-0#/$defs/RflowAssetDatasetFacet";
/// The value of a tag declared as a key alone, as the tags facet's example.
const KEY_ONLY: &str = "true";

/// The standard facets of what an asset declares about itself: empty when
/// it declares no description, owner or tag.
pub(crate) fn descriptive_facets(asset: &AssetStructure) -> Map<String, Value> {
    let mut facets = Map::new();
    if let Some(description) = &asset.description {
        facets.insert(
            "documentation".into(),
            standard(
                DOCUMENTATION,
                json!({"description":description,"contentType":"text/plain"}),
            ),
        );
    }
    if !asset.owners.is_empty() {
        let owners: Vec<Value> = asset
            .owners
            .iter()
            .map(|owner| match &owner.kind {
                Some(kind) => json!({"name":owner.name,"type":kind}),
                None => json!({"name":owner.name}),
            })
            .collect();
        facets.insert(
            "ownership".into(),
            standard(OWNERSHIP, json!({"owners":owners})),
        );
    }
    if !asset.tags.is_empty() {
        let tags: Vec<Value> = asset
            .tags
            .iter()
            .map(|tag| {
                json!({"key":tag.key,"value":tag.value.as_deref().unwrap_or(KEY_ONLY),
                    "source":"declared"})
            })
            .collect();
        facets.insert("tags".into(), standard(TAGS, json!({"tags":tags})));
    }
    facets
}

/// The `DatasetEvent` of the asset `key` as plan `revision` declares it, at
/// `at`: `facets` plus the `rflow_asset` facet.
pub(crate) fn asset_event(
    namespace: &str,
    key: &str,
    revision: &str,
    at: i64,
    mut facets: Map<String, Value>,
) -> Result<Value, flow_model::Error> {
    facets.insert(
        "rflow_asset".into(),
        standard(
            RFLOW_ASSET,
            json!({"level":"declared","asset":key,"planRevision":revision}),
        ),
    );
    Ok(
        json!({"eventTime":time(at)?,"producer":PRODUCER,"schemaURL":SCHEMA,
        "dataset":{"namespace":namespace,"name":key,"facets":facets}}),
    )
}

/// The dataset events of the described assets of every plan revision that
/// a run of `runs` ran, as pending events in `namespace`.
pub(super) fn events<'a>(
    snapshot: &Snapshot,
    namespace: &str,
    runs: impl Iterator<Item = &'a flow_store_api::RunRow>,
) -> Result<Vec<Pending>, flow_model::Error> {
    #[derive(serde::Deserialize)]
    struct Document {
        #[serde(default)]
        structure: flow_engine::structure::Structure,
    }
    let mut first = BTreeMap::<&str, i64>::new();
    for run in runs {
        let at = first
            .entry(run.revision.as_str())
            .or_insert(run.created_at_ms);
        *at = (*at).min(run.created_at_ms);
    }
    let mut out = Vec::new();
    for (revision, at) in first {
        let Some(document) = snapshot.plans.get(revision) else {
            continue;
        };
        let structure = serde_json::from_slice::<Document>(document)
            .map_err(|_| super::UNAVAILABLE)?
            .structure;
        for (key, asset) in &structure.assets {
            let facets = descriptive_facets(asset);
            if facets.is_empty() {
                continue;
            }
            out.push((
                at,
                format!("\0dataset\0{key}\0{revision}"),
                asset_event(namespace, key, revision, at, facets)?,
                [Value::Null, Value::Null, Value::Null],
            ));
        }
    }
    Ok(out)
}
