//! One verified stock orders projection, anchored to the joined native read.
use super::{CatalogCaptureWindow, Error, UNAVAILABLE};
use crate::private_operator_config::read_private_file;
use flow_model::{identity::blob_digest, native_task::Checkpoint};
use flow_runtime::{
    operator_recovery::unix_inbox::trusted_parents, orders_snapshot, orders_target,
};
use flow_store::{
    native_artifacts::LocalArtifacts,
    native_task::{CatalogConsumptionEvidence, CatalogConsumptionPoint},
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

const LANDING_SHAPE: [[&str; 2]; 3] = [
    ["order", "string"],
    ["quantity", "integer"],
    ["seq", "integer"],
];

mod declaration;

/// Locate bytes for verification. A valid snapshot and digest are not
/// evidence that they belong to the original accepted source window.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct SourceObservation {
    snapshot: PathBuf,
    snapshot_sha256: String,
    through: u64,
}

pub(super) fn project(
    db: &Path,
    window: &CatalogCaptureWindow,
    confirmed: &CatalogConsumptionPoint,
    source: &SourceObservation,
    target_db: Option<&Path>,
    transform_declaration: Option<&Path>,
) -> Result<Value, Error> {
    let [batch] = window.original.batches() else {
        return Err(UNAVAILABLE);
    };
    let Some((producer_definition, consumer_definition)) = &window.initial_orders_definitions
    else {
        return Err(UNAVAILABLE);
    };
    let CatalogConsumptionEvidence::Confirmed(delivery) = &confirmed.evidence else {
        return Err(UNAVAILABLE);
    };
    let capture = &batch.batch.capture;
    let uid = rustix::process::geteuid().as_raw();
    trusted_parents(&source.snapshot, uid).map_err(|_| UNAVAILABLE)?;
    let observation = orders_snapshot::observe(
        &source.snapshot,
        &source.snapshot_sha256,
        &Checkpoint::default(),
        0,
        source.through,
    )
    .map_err(|_| UNAVAILABLE)?;
    if &observation.capture != capture || observation.columns != orders_snapshot::V1 {
        return Err(UNAVAILABLE);
    }

    let cas = db.parent().ok_or(UNAVAILABLE)?.join("cas");
    trusted_parents(&cas, uid).map_err(|_| UNAVAILABLE)?;
    let artifacts = LocalArtifacts::open(&cas, &confirmed.requested.deployment.namespace)
        .map_err(|_| UNAVAILABLE)?;
    let landing = &confirmed.materialization;
    let bytes = artifacts
        .read_verified(
            &landing.artifact,
            orders_snapshot::LIMIT,
            Instant::now() + Duration::from_secs(5),
        )
        .map_err(|_| UNAVAILABLE)?;
    if observation.rows.as_deref().map(str::as_bytes) != Some(bytes.as_slice()) {
        return Err(UNAVAILABLE);
    }

    // JSON carries integer values, not the source's declared integer widths.
    let rows: Vec<BTreeMap<String, Value>> =
        serde_json::from_slice(&bytes).map_err(|_| UNAVAILABLE)?;
    if rows.is_empty()
        || !rows.iter().all(|row| {
            row.keys()
                .map(String::as_str)
                .eq(LANDING_SHAPE.map(|[name, _]| name))
                && row["order"].is_string()
                && row["quantity"].is_u64()
                && row["seq"].is_u64()
        })
    {
        return Err(UNAVAILABLE);
    }
    let landing_schema = blob_digest(
        &serde_json::to_vec(&("json-row-shape-v1", LANDING_SHAPE)).map_err(|_| UNAVAILABLE)?,
    );
    let target = if let Some(path) = target_db {
        let confirmation = &delivery.confirmation;
        let observed = orders_target::verify(path, uid, consumer_definition, confirmation)
            .map_err(|_| UNAVAILABLE)?;
        let transform = transform_declaration
            .map(|locator| {
                let pin = observed.declaration_digest.as_deref().ok_or(UNAVAILABLE)?;
                let bytes =
                    read_private_file(locator, uid, declaration::LIMIT).map_err(|_| UNAVAILABLE)?;
                declaration::read(&bytes, pin)
            })
            .transpose()?;
        let mut proof = json!({
            "identity": observed.identity,
            "receipt_digest": confirmation.receipt_digest(),
            "changed_rows": confirmation.changed_rows(),
        });
        if let Some(pin) = observed.declaration_digest {
            proof["declaration_digest"] = json!(pin);
        }
        json!({
            "version": observed.version,
            "schema": observed.schema,
            "declared_transform": transform,
            "observation": proof,
        })
    } else {
        json!({"version": null, "schema": null, "declared_transform": null, "observation": null})
    };
    Ok(json!({
        "format": "rustflow.catalog-orders-capture-lineage/1",
        "source": {
            "revision": capture.revision().ok_or(UNAVAILABLE)?.to_string(),
            "commit": batch.batch.commit,
            "window": capture.window,
            "snapshot_digest": observation.snapshot_pin,
            "schema": capture.schema,
            "columns": observation.columns,
        },
        "landing": {
            "materialization": landing.id,
            "artifact_digest": landing.artifact.blob_digest(),
            "schema": landing_schema,
            "columns": LANDING_SHAPE,
        },
        "producer": {
            "invocation": window.producer_receipt.completion.fence.invocation,
            "definition": producer_definition,
        },
        "consumer": {
            "invocation": delivery.consumer_receipt.completion.fence.invocation,
            "definition": consumer_definition,
            "confirmation_commit": delivery.consumer_receipt.completion.commit,
        },
        "target": target,
    }))
}
