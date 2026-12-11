//! One exact accepted materialization and its supplied scalar inputs.

use super::*;
use flow_model::asset::content_ref;
use preview_materialization::PreviewSuppliedInput;
use serde::Serialize;

#[derive(Serialize)]
pub struct CatalogSuppliedInputs {
    run: String,
    revision: String,
    materialization: String,
    commit: String,
    edges: [PreviewSuppliedInput; 2],
}

impl SqliteTaskStore {
    /// Select the one closed SQLite materialization chain, with its exact
    /// supplied inputs and accepted run, in the same read-only transaction.
    /// When archives are selected, their ACKed membership must include the
    /// selected materialization commit.
    pub fn read_catalog_export_with_supplied_inputs(
        &self,
        run: &str,
        asset: &str,
        materialization: &str,
        commit: &str,
        batches: &[String],
    ) -> Result<(CatalogAcceptedRun, CatalogSuppliedInputs)> {
        require(
            self.conn.is_readonly(rusqlite::MAIN_DB)?
                && run == preview_materialization::RUN
                && local_preview::valid_preview_asset_key(asset)
                && content_ref(materialization, "materialization").is_ok()
                && valid_key(commit),
        )?;
        let (mut read, _, supplied) =
            self.read_catalog_run_selection(run, &[], batches, &[], |tx, read| {
                let report = preview_materialization::inspect(tx, &read.deployment, asset)?;
                let selected = report.materialization.ok_or(Rejection::Conflict)?;
                require(selected.id == materialization && selected.commit == commit)?;
                require(
                    batches.is_empty()
                        || read
                            .archives
                            .iter()
                            .any(|batch| batch.events.iter().any(|event| event.event_id == commit)),
                )?;
                let edges = report
                    .supplied_inputs
                    .ok_or(Rejection::Conflict)?
                    .try_into()
                    .map_err(|_| CommandError::Format)?;
                let receipt = read
                    .tasks
                    .iter()
                    .map(|task| &task.receipt.completion)
                    .find(|completion| completion.commit == commit)
                    .ok_or(CommandError::Format)?;
                require(
                    receipt.status == OutcomeStatus::Succeeded
                        && receipt.fence.deployment == read.deployment
                        && receipt.fence.invocation.task == report.task,
                )?;
                Ok(CatalogSuppliedInputs {
                    run: run.into(),
                    revision: receipt.fence.invocation.revision.clone(),
                    materialization: selected.id,
                    commit: selected.commit,
                    edges,
                })
            })?;
        read.assets.push((asset.into(), materialization.into()));
        Ok((read, supplied))
    }
}
