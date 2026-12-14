//! Select the original attested landing and its own ACKed history from one cut.
use super::*;
use crate::native_task::{
    CatalogAcceptedRun, CatalogAcceptedTask, catalog_read::capture_accepted_ms_at,
    outbox::load_batch, require_active,
};
use serde::Deserialize;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CatalogAttestedCaptureSelection {
    pub source: String,
    pub revision: i64,
    pub commit: String,
    pub materialization: String,
    pub evaluated_at: u64,
}

impl SqliteTaskStore {
    pub(in crate::native_task) fn read_attested_capture_catalog(
        &self,
        selection: &CatalogAttestedCaptureSelection,
        batch_id: &str,
    ) -> Result<(CatalogAcceptedRun, Value)> {
        self.read_attested_capture_catalog_cut(selection, batch_id, None)
    }

    /// Read the original capture, clock and SQL ACK from a settled inactive
    /// deployment. The copy's own holds are required; landing CAS is not.
    pub fn read_inactive_attested_capture_catalog(
        &self,
        expected: &flow_model::native_task::Deployment,
        selection: &CatalogAttestedCaptureSelection,
        batch_id: &str,
    ) -> Result<(CatalogAcceptedRun, Value)> {
        self.read_attested_capture_catalog_cut(selection, batch_id, Some(expected))
    }

    fn read_attested_capture_catalog_cut(
        &self,
        selection: &CatalogAttestedCaptureSelection,
        batch_id: &str,
        inactive: Option<&flow_model::native_task::Deployment>,
    ) -> Result<(CatalogAcceptedRun, Value)> {
        require(
            self.conn.is_readonly(rusqlite::MAIN_DB)?
                && selection.source == SOURCE
                && selection.revision == 1
                && selection.evaluated_at <= MAX_UNIX_SECOND
                && flow_model::asset::content_ref(&selection.materialization, "materialization")
                    .is_ok(),
        )?;
        let tx = self.conn.unchecked_transaction()?;
        if let Some(expected) = inactive {
            require(expected == &self.deployment)?;
            super::super::preview_recovery::validate_inactive_attested_capture_metadata(
                &tx, expected,
            )?;
        } else {
            require_active(&tx, &self.deployment)?;
        }
        let captured_at = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| CommandError::Format)?
            .as_secs();
        let (capture, receipt, proof) = self.select_event_time_at(
            &tx,
            &selection.source,
            selection.revision,
            &selection.commit,
            &selection.materialization,
        )?;
        require(proof.attachment.is_some())?;
        let accepted_ms = capture_accepted_ms_at(&tx, &receipt)?;
        let report = proof.report(
            self,
            &capture,
            &receipt,
            selection.evaluated_at,
            Instant::now() + Duration::from_secs(30),
        )?;
        let fence = &receipt.completion.fence;
        let attempts = vec![(fence.attempt.clone(), "accepted success".into())];
        let batch =
            load_batch(&tx, &self.deployment.namespace, batch_id)?.ok_or(Rejection::Conflict)?;
        require(
            batch.events.len() == 1 && inactive.is_none_or(|expected| expected == &batch.source),
        )?;
        let mut read = CatalogAcceptedRun {
            deployment: self.deployment.clone(),
            captured_at,
            tasks: vec![CatalogAcceptedTask { receipt, attempts }],
            assets: Vec::new(),
            archives: Vec::new(),
        };
        read.attach_acknowledged_archives(vec![batch])?;
        tx.commit()?;
        Ok((
            read,
            json!({
                "event_time": report,
                "acceptance_clock": {"accepted_ms": accepted_ms.to_string()},
            }),
        ))
    }
}
