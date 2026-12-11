//! One exact accepted materialization and its supplied scalar inputs.

use super::*;
use flow_model::asset::content_ref;
use preview_materialization::{PreviewMaterializationReport, PreviewSuppliedInput};
use serde::{Deserialize, Serialize};

/// Select the closed supplied-input projection for the request's one asset.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CatalogSuppliedInputSelection {
    pub materialization: String,
    pub commit: String,
}

impl CatalogSuppliedInputSelection {
    pub fn is_valid(&self) -> bool {
        content_ref(&self.materialization, "materialization").is_ok() && valid_key(&self.commit)
    }
}

#[derive(Serialize)]
pub struct CatalogSuppliedInputs {
    run: String,
    revision: String,
    materialization: String,
    commit: String,
    edges: [PreviewSuppliedInput; 2],
}

impl CatalogSuppliedInputs {
    /// Bind an exact verified materialization report to its successful
    /// receipt in the accepted run. Both inputs must come from the same
    /// native read snapshot.
    #[doc(hidden)]
    pub fn from_materialization(
        read: &CatalogAcceptedRun,
        run: &str,
        asset: &str,
        materialization: &str,
        commit: &str,
        report: PreviewMaterializationReport,
    ) -> Result<Self> {
        let selected = report.materialization.ok_or(Rejection::Conflict)?;
        require(
            report.asset == asset
                && report.status == "succeeded"
                && selected.id == materialization
                && selected.commit == commit,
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
                && receipt.fence.invocation.run == run
                && receipt.fence.invocation.task == report.task,
        )?;
        Ok(Self {
            run: run.into(),
            revision: receipt.fence.invocation.revision.clone(),
            materialization: selected.id,
            commit: selected.commit,
            edges,
        })
    }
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
                require(
                    batches.is_empty()
                        || read
                            .archives
                            .iter()
                            .any(|batch| batch.events.iter().any(|event| event.event_id == commit)),
                )?;
                CatalogSuppliedInputs::from_materialization(
                    read,
                    run,
                    asset,
                    materialization,
                    commit,
                    report,
                )
            })?;
        read.assets.push((asset.into(), materialization.into()));
        Ok((read, supplied))
    }
}
