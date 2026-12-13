//! Passive materialization recency from one exact retained capture.
use super::*;
use flow_model::native_task::EmptyCapture;

#[derive(Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CaptureFreshnessStatus {
    Fresh,
    Stale,
    Unknown,
}

#[derive(Debug, PartialEq, Eq)]
pub struct CaptureFreshness {
    pub capture: EmptyCapture,
    pub receipt: Receipt,
    pub accepted_ms: i64,
    pub fresh_until_ms: i64,
    pub status: CaptureFreshnessStatus,
}

#[derive(Clone, Copy)]
pub struct CaptureRecencyPolicy {
    pub at_ms: i64,
    pub max_age_ms: i64,
}

#[derive(Debug, PartialEq, Eq)]
pub struct CaptureRecency {
    pub at_ms: i64,
    pub max_age_ms: i64,
    pub accepted_ms: i64,
    pub fresh_until_ms: i64,
    pub status: CaptureFreshnessStatus,
}

/// Evaluate the original producer receipt already verified in this snapshot.
pub(super) fn read_capture_recency_at(
    tx: &rusqlite::Transaction<'_>,
    receipt: &Receipt,
    policy: CaptureRecencyPolicy,
) -> Result<CaptureRecency> {
    let CaptureRecencyPolicy { at_ms, max_age_ms } = policy;
    require(at_ms >= 0 && max_age_ms > 0)?;
    let accepted_ms = capture_accepted_ms_at(tx, receipt)?;
    let fresh_until_ms = accepted_ms
        .checked_add(max_age_ms)
        .ok_or(Rejection::Invalid)?;
    let status = if at_ms < accepted_ms {
        CaptureFreshnessStatus::Unknown
    } else if at_ms < fresh_until_ms {
        CaptureFreshnessStatus::Fresh
    } else {
        CaptureFreshnessStatus::Stale
    };
    Ok(CaptureRecency {
        at_ms,
        max_age_ms,
        accepted_ms,
        fresh_until_ms,
        status,
    })
}

pub(in crate::native_task) fn capture_accepted_ms_at(
    conn: &rusqlite::Connection,
    receipt: &Receipt,
) -> Result<i64> {
    let accepted_ms: i64 = conn
        .query_row(
            "SELECT accepted_ms FROM capture_landing_clock WHERE commit_id = ?1",
            [&receipt.completion.commit],
            |row| row.get(0),
        )
        .optional()?
        .ok_or(CommandError::Format)?;
    if accepted_ms <= 0 {
        return Err(CommandError::Format);
    }
    Ok(accepted_ms)
}

impl SqliteTaskStore {
    pub(in crate::native_task) fn select_capture_landing_at(
        tx: &rusqlite::Connection,
        deployment: &Deployment,
        source: &str,
        revision: i64,
        commit: &str,
    ) -> Result<(flow_model::native_task::AcceptedCaptureBatch, Receipt)> {
        require(valid_key(source) && revision > 0 && valid_key(commit))?;
        // Pin the deployment and history together, including on an inactive copy.
        let same_deployment: bool = tx.query_row(
            "SELECT EXISTS (SELECT 1 FROM deployment
              WHERE singleton = 1 AND namespace = ?1 AND incarnation = ?2)",
            params![deployment.namespace, deployment.incarnation],
            |row| row.get(0),
        )?;
        if !same_deployment {
            return Err(Rejection::Stale.into());
        }
        let page = checkpoint::capture_batches(
            tx,
            &deployment.namespace,
            source,
            revision,
            revision - 1,
            1,
        )?;
        let [batch]: [_; 1] = page.batches.try_into().map_err(|_| Rejection::Conflict)?;
        if batch.commit != commit || batch.capture.revision() != Some(revision) {
            return Err(Rejection::Conflict.into());
        }
        let receipt = Self::read_catalog_capture_receipt_at(tx, deployment, &batch)?;
        Ok((batch, receipt))
    }

    /// Select one original landing and assess it at the supplied Unix-ms cut.
    /// No clock is read during evaluation. An inactive same-incarnation copy
    /// can still report the original evidence; this query grants no authority.
    pub fn read_capture_freshness(
        &self,
        source: &str,
        revision: i64,
        commit: &str,
        materialization: &str,
        at_ms: i64,
        max_age_ms: i64,
    ) -> Result<CaptureFreshness> {
        require(
            self.conn.is_readonly(rusqlite::MAIN_DB)?
                && flow_model::asset::content_ref(materialization, "materialization").is_ok(),
        )?;
        let tx = self.conn.unchecked_transaction()?;
        let (batch, receipt) =
            Self::select_capture_landing_at(&tx, &self.deployment, source, revision, commit)?;
        if !matches!(&batch.materializations[..], [landing] if landing.id == materialization) {
            return Err(Rejection::Conflict.into());
        }
        let recency =
            read_capture_recency_at(&tx, &receipt, CaptureRecencyPolicy { at_ms, max_age_ms })?;
        tx.commit()?;
        Ok(CaptureFreshness {
            capture: batch.capture,
            receipt,
            accepted_ms: recency.accepted_ms,
            fresh_until_ms: recency.fresh_until_ms,
            status: recency.status,
        })
    }
}
