//! The partition facts of a reader snapshot (R32-M4-01, PT-10): each
//! domain the snapshot holds with its current revision (a static domain's
//! keys, a time domain's timezone), each asset's binding, each run's
//! pinned selections and each invocation's pinned input slices. Stored
//! rows only; nothing is recomputed.

use flow_store::native_task::{
    CatalogWorkspaceDomain, CatalogWorkspaceSelection, CatalogWorkspaceSlicePin,
};
use flow_store_api::read::Snapshot;
use std::collections::BTreeMap;

/// The domains, by name (the snapshot's order).
pub(super) fn domains(snapshot: &Snapshot) -> Vec<CatalogWorkspaceDomain> {
    snapshot
        .partition_domains
        .iter()
        .map(|d| {
            let document: serde_json::Value =
                serde_json::from_str(&d.document).unwrap_or(serde_json::Value::Null);
            let keys = (d.kind == flow_store_api::partitions::DomainKind::Static)
                .then(|| {
                    document["keys"].as_array().map(|keys| {
                        keys.iter()
                            .filter_map(|k| k.as_str().map(str::to_owned))
                            .collect()
                    })
                })
                .flatten();
            CatalogWorkspaceDomain {
                name: d.name.clone(),
                kind: d.kind.as_str().to_owned(),
                state: d.state.as_str().to_owned(),
                revision: d.revision,
                keys,
                timezone: document["timezone"].as_str().map(str::to_owned),
            }
        })
        .collect()
}

pub(super) fn asset_domains(snapshot: &Snapshot) -> BTreeMap<String, String> {
    snapshot
        .asset_partitions
        .iter()
        .map(|b| (b.asset.clone(), b.domain.clone()))
        .collect()
}

/// By (run, domain), the snapshot's order.
pub(super) fn selections(snapshot: &Snapshot) -> Vec<CatalogWorkspaceSelection> {
    snapshot
        .run_partitions
        .iter()
        .map(|p| CatalogWorkspaceSelection {
            run: p.run.clone(),
            domain: p.domain.clone(),
            revision: p.revision,
            selection: p.selection.clone(),
            count: p.count,
        })
        .collect()
}

/// By (run, task, parameter, key), the snapshot's order.
pub(super) fn slice_pins(snapshot: &Snapshot) -> Vec<CatalogWorkspaceSlicePin> {
    snapshot
        .asset_inputs
        .iter()
        .map(|i| CatalogWorkspaceSlicePin {
            run: i.run.clone(),
            task: i.task.clone(),
            parameter: i.parameter.clone(),
            key: (!i.partition_key.is_empty()).then(|| i.partition_key.clone()),
            asset: i.asset.clone(),
            state: i.state.as_str().to_owned(),
            commit: i.commit.clone(),
            source_run: i.source_run.clone(),
            epoch: i.epoch,
        })
        .collect()
}
