//! Coordinate derivation for one owner-pinned registered UTC landing day.
use super::schedule_profile::{INVALID, RegisteredLanding};
use flow_model::{
    Error, Limits,
    asset::{AssetKey, AssetPayload, DeploymentScope, PartitionCoordinate},
    identity::blob_digest,
    native_task::Deployment,
    release::AssetCoordinate,
    result_bundle::EmptyOutputSlot,
};
use serde_json::{Value, json};

const LIMITS: Limits = Limits {
    bytes: 4096,
    depth: 16,
    nodes: 256,
    integer_digits: 20,
};

impl RegisteredLanding {
    pub(crate) fn day_value(day: i64) -> Value {
        json!({"tag": "int", "decimal": day.to_string()})
    }

    pub(super) fn slot(&self, deployment: &Deployment, day: i64) -> Result<EmptyOutputSlot, Error> {
        let key = AssetPayload::Key(AssetKey::new(
            &deployment.namespace,
            &["orders-landing".into()],
            LIMITS,
        )?);
        let record = key.record(LIMITS)?;
        let asset = record["record_id"].as_str().ok_or(INVALID)?.to_owned();
        let coordinate = AssetCoordinate {
            asset_key_id: asset.clone(),
            scope: DeploymentScope {
                name: vec!["scheduled-orders".into()],
                account_scope: deployment.namespace.clone(),
                resource_scope: deployment.incarnation.clone(),
            },
            partition: Some(PartitionCoordinate {
                space_revision_id: self.space_revision.clone(),
                values: [("utc_day".into(), Self::day_value(day))].into(),
            }),
        }
        .id(LIMITS)?;
        // Pin the registry workspace in the output contract while leaving the
        // filesystem location out of the identity of the original batch.
        let binding = blob_digest(
            format!(
                "rustflow/scheduled-orders-registered-landing/v1\0{}\0{coordinate}",
                self.workspace_id
            )
            .as_bytes(),
        );
        Ok(EmptyOutputSlot {
            coordinate,
            binding: format!("asset_binding:{binding}"),
            asset,
        })
    }
}
