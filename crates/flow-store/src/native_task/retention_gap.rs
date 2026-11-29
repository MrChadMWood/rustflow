//! Operator-authorized metadata, not artifact deletion or consumption.
use super::*;
use flow_model::{native_consumption::ConsumptionScope, native_selection::CaptureSelectionRequest};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetentionDecision {
    pub actor: String,
    /// Digest of an authorized retention decision, not an object-read error.
    pub digest: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetentionGap {
    pub scope: String,
    pub materialization: String,
    pub capture_commit: String,
    pub decision: RetentionDecision,
    pub recorded_ms: i64,
}

/// One pending metadata page with its recorded gaps, in input order.
#[derive(Debug, PartialEq, Eq)]
pub struct PendingCapturePage {
    pub selection: flow_model::native_selection::PendingCaptureSelection,
    pub gaps: Vec<RetentionGap>,
}

pub(super) fn read_pending(
    conn: &Connection,
    selection: &flow_model::native_selection::PendingCaptureSelection,
) -> Result<Vec<RetentionGap>> {
    let inputs: Vec<_> = selection
        .batches()
        .iter()
        .flat_map(|b| &b.batch.materializations)
        .collect();
    let ids: Vec<_> = inputs.iter().map(|m| m.id.as_str()).collect();
    let keys = serde_json::to_string(&ids).map_err(|_| CommandError::Format)?;
    let scope = selection.scope().digest();
    let mut query = conn.prepare(
        "SELECT materialization,capture_commit,actor,decision,recorded_ms FROM retention_gap
        WHERE scope = ?1 AND materialization IN (SELECT value FROM json_each(?2))",
    )?;
    let mut rows = query.query(params![scope, keys])?;
    let mut gaps = std::collections::BTreeMap::new();
    while let Some(row) = rows.next()? {
        let id: String = row.get(0)?;
        gaps.insert(
            id.clone(),
            RetentionGap {
                scope: scope.clone(),
                materialization: id,
                capture_commit: row.get(1)?,
                decision: RetentionDecision {
                    actor: row.get(2)?,
                    digest: row.get(3)?,
                },
                recorded_ms: row.get(4)?,
            },
        );
    }
    inputs
        .into_iter()
        .filter_map(|input| {
            gaps.remove(&input.id).map(|gap| {
                if gap.capture_commit != input.commit
                    || !valid_key(&gap.decision.actor)
                    || !valid_digest(&gap.decision.digest)
                {
                    return Err(CommandError::Format);
                }
                Ok(gap)
            })
        })
        .collect()
}

impl SqliteTaskStore {
    /// Retain a decision for one exact accepted input. The trusted operator
    /// adapter must check authority and policy for this scope and materialization.
    /// Authorization runs outside SQL and must not delete anything.
    pub fn record_retention_gap(
        &mut self,
        request: &CaptureSelectionRequest<'_>,
        decision: &RetentionDecision,
        authorize: impl FnOnce(&ConsumptionScope, &NativeMaterialization, &RetentionDecision) -> bool,
    ) -> Result<RetentionGap> {
        require(
            valid_key(&decision.actor)
                && valid_digest(&decision.digest)
                && request.exact_inputs.is_some_and(|ids| ids.len() == 1),
        )?;
        let selection = self.plan_capture_inputs(request)?;
        let materialization = &selection.batches()[0].batch.materializations[0];
        let scope = selection.scope().digest();
        if read(&self.conn, &scope, &materialization.id)?.is_none() {
            require(authorize(selection.scope(), materialization, decision))?;
        }
        self.write(|tx, _| {
            if let Some(prior) = read(tx, &scope, &materialization.id)? {
                if prior.decision == *decision && prior.capture_commit == materialization.commit {
                    return Ok(prior);
                }
                return Err(Rejection::Conflict.into());
            }
            if super::consumption::lookup_input(tx, &scope, &materialization.id)?.is_some() {
                return Err(Rejection::Conflict.into());
            }
            let recorded_ms = now(tx)?;
            tx.execute(
                "INSERT INTO retention_gap VALUES (?1,?2,?3,?4,?5,?6)",
                params![
                    scope,
                    materialization.id,
                    materialization.commit,
                    decision.actor,
                    decision.digest,
                    recorded_ms
                ],
            )?;
            Ok(RetentionGap {
                scope,
                materialization: materialization.id.clone(),
                capture_commit: materialization.commit.clone(),
                decision: decision.clone(),
                recorded_ms,
            })
        })
    }

    /// Historical expiry evidence; consult independently of consumption.
    pub fn retention_gap(
        &self,
        scope: &ConsumptionScope,
        materialization: &str,
    ) -> Result<Option<RetentionGap>> {
        require(scope.application_digest(materialization).is_ok())?;
        read(&self.conn, &scope.digest(), materialization)
    }
}

fn read(conn: &Connection, scope: &str, id: &str) -> Result<Option<RetentionGap>> {
    Ok(conn.query_row("SELECT capture_commit,actor,decision,recorded_ms FROM retention_gap WHERE scope = ?1 AND materialization = ?2", params![scope,id], |row| {
        Ok(RetentionGap { scope: scope.into(), materialization: id.into(), capture_commit: row.get(0)?,
            decision: RetentionDecision { actor: row.get(1)?, digest: row.get(2)? }, recorded_ms: row.get(3)? })
    }).optional()?)
}

#[cfg(target_os = "linux")]
pub(super) fn validate_history(conn: &Connection, namespace: &str) -> Result<()> {
    let mut query = conn.prepare("SELECT g.scope,g.materialization,g.capture_commit,g.actor,g.decision,a.bundle,a.succeeded,c.batch_digest
        FROM retention_gap g JOIN source_capture c ON c.commit_id = g.capture_commit JOIN accepted a ON a.commit_id = c.commit_id")?;
    let mut rows = query.query([])?;
    while let Some(row) = rows.next()? {
        if !valid_digest(row.get_ref(0)?.as_str().map_err(|_| CommandError::Format)?)
            || !valid_key(row.get_ref(3)?.as_str().map_err(|_| CommandError::Format)?)
            || !valid_digest(row.get_ref(4)?.as_str().map_err(|_| CommandError::Format)?)
        {
            return Err(CommandError::Format);
        }
        let commit: String = row.get(2)?;
        let materialization: String = row.get(1)?;
        let bytes: Option<Vec<u8>> = row.get(5)?;
        let digest: Option<String> = row.get(7)?;
        let bundle = super::bundle::decode_retained_bundle(
            bytes.as_deref().ok_or(CommandError::Format)?,
            row.get(6)?,
            digest.as_deref().ok_or(CommandError::Format)?,
            namespace,
        )?;
        if !NativeMaterialization::from_accepted_bundle(&commit, &bundle)
            .iter()
            .any(|m| m.id == materialization)
        {
            return Err(CommandError::Format);
        }
    }
    Ok(())
}
