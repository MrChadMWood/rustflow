//! Stable owner-selected target identity, separate from a cut or request key.

use super::{CommandError, Deployment, Rejection, Result, SqliteTaskStore, TriggerRun, catalog};
use crate::native_task::write_scope;
use flow_model::{
    Error,
    protected_admission::{StableKey, WriteScope, WriteSet},
};
use rusqlite::{Connection, OptionalExtension, params};

pub(super) const TRIGGER_PREFIX: &str = "ordinary-sensor-v1:mapped-slice-v1:";

/// One explicit asset slice in the native store's coordination namespace.
/// Its owner must use the same canonical IDs for all participating writers.
#[derive(PartialEq, Eq)]
pub struct SensorTargetSlice {
    asset: StableKey,
    slice: StableKey,
}

impl SensorTargetSlice {
    pub fn new(asset: &str, slice: &str) -> std::result::Result<Self, Error> {
        Ok(Self {
            asset: StableKey::new(asset)?,
            slice: StableKey::new(slice)?,
        })
    }

    pub(super) fn keys(&self) -> (&str, &str) {
        (self.asset.as_str(), self.slice.as_str())
    }

    fn writes(&self, deployment: &Deployment) -> Result<WriteSet> {
        let namespace = StableKey::new(&deployment.namespace).map_err(|_| CommandError::Format)?;
        WriteSet::new(
            namespace,
            &[WriteScope::Asset {
                asset: self.asset.clone(),
                partition: Some(self.slice.clone()),
            }],
        )
        .map_err(|_| CommandError::Format)
    }

    pub(super) fn stage(&self, tx: &Connection, trigger: &str, key: &str) -> Result<()> {
        if let Some((retained, _)) = read(tx, trigger, key)? {
            // Rediscovery links the original intent without reacquiring it,
            // even if a later request now owns this scope.
            return if retained == *self {
                Ok(())
            } else {
                Err(Rejection::Conflict.into())
            };
        }
        let (asset, slice) = self.keys();
        let pending: bool = tx.query_row(
            "SELECT EXISTS (SELECT 1 FROM sensor_target_slice
             WHERE asset = ?1 AND slice = ?2 AND projected = 0)",
            params![asset, slice],
            |row| row.get(0),
        )?;
        if pending || write_scope::asset_slice_in_flight(tx, asset, slice)? {
            return Err(CommandError::Selection(Error("SENSOR_TARGET_IN_FLIGHT")));
        }
        tx.execute(
            "INSERT INTO sensor_target_slice (trigger_key, request_key, asset, slice)
             VALUES (?1, ?2, ?3, ?4)",
            params![trigger, key, asset, slice],
        )?;
        Ok(())
    }

    pub(super) fn compare(
        tx: &Connection,
        trigger: &str,
        key: &str,
        expected: &Self,
    ) -> Result<()> {
        if read(tx, trigger, key)?.is_some_and(|(retained, _)| retained == *expected) {
            return Ok(());
        }
        Err(CommandError::Format)
    }
}

fn read(tx: &Connection, trigger: &str, key: &str) -> Result<Option<(SensorTargetSlice, bool)>> {
    let row = tx
        .query_row(
            "SELECT asset, slice, projected FROM sensor_target_slice
             WHERE (trigger_key, request_key) = (?1, ?2)",
            params![trigger, key],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get(2)?,
                ))
            },
        )
        .optional()?;
    row.map(|(asset, slice, projected)| {
        let scope = SensorTargetSlice::new(&asset, &slice).map_err(|_| CommandError::Format)?;
        Ok((scope, projected))
    })
    .transpose()
}

/// Called only after exact run creation/lookup in the same native writer.
/// Catalog planning can subsequently verify the existing root as usual.
pub(super) fn project(
    tx: &Connection,
    deployment: &Deployment,
    run: &TriggerRun,
    fresh_run: bool,
) -> Result<()> {
    let (scope, projected) =
        read(tx, &run.trigger, &run.request.key)?.ok_or(CommandError::Format)?;
    if projected == fresh_run {
        return Err(CommandError::Format);
    }
    let pin = run.request.catalog_cut()?.ok_or(CommandError::Format)?;
    let cut = catalog::read_cut(tx, pin)?.ok_or(CommandError::Format)?;
    let (invocation, placement) = catalog::catalog_root(&cut, &run.id)?;
    let writes = scope.writes(deployment)?;
    if projected {
        catalog::check_planned(tx, &invocation, &placement)?;
        if !write_scope::matches_declaration(tx, &invocation.id, Some(&writes))? {
            return Err(CommandError::Format);
        }
    } else {
        SqliteTaskStore::prepare_scoped_sensor_submission(&invocation, &placement, &writes)?(
            tx, deployment,
        )?;
        if tx.execute(
            "UPDATE sensor_target_slice SET projected = 1
             WHERE (trigger_key, request_key) = (?1, ?2)",
            params![run.trigger, run.request.key],
        )? != 1
        {
            return Err(CommandError::Format);
        }
    }
    Ok(())
}
