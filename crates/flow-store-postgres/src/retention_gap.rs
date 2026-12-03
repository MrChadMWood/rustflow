//! Operator-authorized metadata, not artifact deletion or consumption.
use super::*;

pub(super) fn read_pending(
    tx: &mut Transaction<'_>,
    selection: &flow_model::native_selection::PendingCaptureSelection,
) -> Result<Vec<RetentionGap>, Error> {
    let inputs: Vec<_> = selection
        .batches()
        .iter()
        .flat_map(|b| &b.batch.materializations)
        .collect();
    let ids: Vec<_> = inputs.iter().map(|m| m.id.as_str()).collect();
    let scope = selection.scope().digest();
    let mut gaps = std::collections::BTreeMap::new();
    for row in tx.query("SELECT materialization,capture_commit,actor,decision,recorded_ms FROM flow_native_v1.retention_gap
        WHERE scope = $1 AND materialization = ANY($2)", &[&scope, &ids])? {
        let id: String = row.try_get(0)?;
        gaps.insert(id.clone(), RetentionGap { scope: scope.clone(), materialization: id, capture_commit: row.try_get(1)?,
            decision: RetentionDecision { actor: row.try_get(2)?, digest: row.try_get(3)? }, recorded_ms: row.try_get(4)? });
    }
    inputs
        .into_iter()
        .filter_map(|input| {
            gaps.remove(&input.id).map(|gap| {
                if gap.capture_commit != input.commit {
                    return Err(Error::Invariant);
                }
                Ok(gap)
            })
        })
        .collect()
}
use flow_model::{native_consumption::ConsumptionScope, native_selection::CaptureSelectionRequest};

impl PostgresTasks {
    /// Authorize a decision outside SQL, then record it for one exact pending input.
    /// The adapter must check authority and policy; it must not delete anything.
    pub fn record_retention_gap(
        &mut self,
        request: &CaptureSelectionRequest<'_>,
        decision: &RetentionDecision,
        authorize: impl FnOnce(&ConsumptionScope, &NativeMaterialization, &RetentionDecision) -> bool,
    ) -> Result<RetentionGap, Error> {
        validate(
            valid_key(&decision.actor)
                && valid_digest(&decision.digest)
                && request.exact_inputs.is_some_and(|ids| ids.len() == 1),
        )?;
        let selection = self.plan_capture_inputs(request)?;
        let materialization = &selection.batches()[0].batch.materializations[0];
        let scope = selection.scope().digest();
        if self
            .inspect(|tx| read(tx, &scope, &materialization.id))?
            .is_none()
        {
            validate(authorize(selection.scope(), materialization, decision))?;
        }
        self.command(|tx| {
            lock_scope(tx, &scope)?;
            // READ COMMITTED takes a fresh snapshot after the lock wait.
            if let Some(prior) = read(tx, &scope, &materialization.id)? {
                if prior.decision == *decision && prior.capture_commit == materialization.commit { return Ok(prior); }
                return Err(Rejection::Conflict.into());
            }
            if tx.query_opt("SELECT 1 FROM flow_native_v1.consumed_input WHERE scope = $1 AND materialization = $2",
                &[&scope,&materialization.id])?.is_some() {
                return Err(Rejection::Conflict.into());
            }
            let recorded_ms = clock_ms(tx)?;
            tx.execute("INSERT INTO flow_native_v1.retention_gap VALUES ($1,$2,$3,$4,$5,$6)",
                &[&scope,&materialization.id,&materialization.commit,&decision.actor,&decision.digest,&recorded_ms])?;
            Ok(RetentionGap { scope, materialization: materialization.id.clone(), capture_commit: materialization.commit.clone(), decision: decision.clone(), recorded_ms })
        })
    }

    /// Historical expiry evidence; consult independently of consumption.
    pub fn retention_gap(
        &self,
        scope: &ConsumptionScope,
        materialization: &str,
    ) -> Result<Option<RetentionGap>, Error> {
        validate(scope.application_digest(materialization).is_ok())?;
        self.inspect(|tx| read(tx, &scope.digest(), materialization))
    }
}

/// Progress writers and protected claims lock one consumer scope; collisions only serialize
/// unrelated work and never enter the identity or lookup predicates.
pub(super) fn lock_scope(tx: &mut impl TransactionSql, scope: &str) -> Result<(), Error> {
    tx.query_one(
        "SELECT pg_advisory_xact_lock(hashtextextended($1, 719032))",
        &[&scope],
    )?;
    Ok(())
}

fn read(tx: &mut Transaction<'_>, scope: &str, id: &str) -> Result<Option<RetentionGap>, Error> {
    tx.query_opt("SELECT capture_commit,actor,decision,recorded_ms FROM flow_native_v1.retention_gap WHERE scope = $1 AND materialization = $2", &[&scope,&id])?
        .map(|row| Ok(RetentionGap { scope: scope.into(), materialization: id.into(), capture_commit: row.try_get(0)?,
            decision: RetentionDecision { actor: row.try_get(1)?, digest: row.try_get(2)? }, recorded_ms: row.try_get(3)? })).transpose()
}

pub(super) fn validate_history(tx: &mut Transaction<'_>, namespace: &str) -> Result<(), Error> {
    tx.batch_execute("DECLARE restored_retention_gaps NO SCROLL CURSOR FOR
        SELECT g.materialization,g.capture_commit,a.bundle,a.succeeded,c.batch_digest
        FROM flow_native_v1.retention_gap g JOIN flow_native_v1.source_capture c ON c.commit_id = g.capture_commit
        JOIN flow_native_v1.acceptance a ON a.commit_id = c.commit_id")?;
    loop {
        let rows = tx.query("FETCH FORWARD 16 FROM restored_retention_gaps", &[])?;
        if rows.is_empty() {
            break;
        }
        for row in rows {
            let id: &str = row.try_get(0)?;
            let commit: &str = row.try_get(1)?;
            let bytes = row
                .try_get::<_, Option<&[u8]>>(2)?
                .ok_or(Error::Invariant)?;
            let digest = row.try_get::<_, Option<&str>>(4)?.ok_or(Error::Invariant)?;
            let bundle = super::bundle::decode_bytes(bytes, digest, namespace)?;
            if !row.try_get::<_, bool>(3)?
                || super::materialization::s3_outputs(&bundle).is_none()
                || !NativeMaterialization::from_accepted_bundle(commit, &bundle)
                    .iter()
                    .any(|m| m.id == id)
            {
                return Err(Error::Invariant);
            }
        }
    }
    tx.batch_execute("CLOSE restored_retention_gaps")?;
    Ok(())
}
