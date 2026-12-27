//! The `automation_evaluations` history dataset over
//! `history_evaluation_batch` and `automation.exported_evaluation` (format
//! 217), written once for both SQL backends like the run batches.
//!
//! ```text
//! reserve_evaluations ──► render + publish one file ──► acknowledge_evaluations
//!  resume the open batch,     (outside the store)         record the file's pin
//!  else reserve (E, L] of                                 and move the
//!  the first automation due                               automation's
//!                                                         exported_evaluation
//!                                                         to L, together
//! ```
//!
//! A batch holds the evaluations `(first_evaluation, last_evaluation]` of
//! one automation, where `first_evaluation` is the automation's
//! `exported_evaluation` when it was reserved. A live automation is due once
//! `limit` evaluations above its watermark exist, so a batch of it is always
//! full; an ended one (it evaluates no more) is due for whatever remains.
//! Evaluation rows are immutable and `retention.automation` removes none
//! above the watermark while a history destination is applied, so after a
//! stop between publication and acknowledgement the resumed batch renders
//! the same bytes. A batch's range may hold fewer rows than its width:
//! retention without a destination may have removed some before one was
//! applied.

use super::{Digest, HistoryRunsPin, corrupt};
use crate::automation::evaluations as evaluation_rows;
use crate::partitions::{self, EvaluationBatchRow, PartitionMutation};
use crate::read::{Cells, Param, Session, Statement, deployment, render};
use crate::rows::{AutomationEvaluationRow, AutomationState};
use crate::schema::Type;
use crate::{StoreError, StoreResult};
use flow_model::native_task::valid_digest;

/// Lock key that serialises evaluation-batch reservations of one deployment.
const HISTORY_EVALUATIONS_LOCK: &str = "rustflow/history-evaluations";
/// Most evaluations one batch holds, and the width a live automation's
/// batch waits for.
pub const MAX_EVALUATION_BATCH: u32 = 256;

/// The identity of the batch of `automation`'s evaluations `(first, last]`
/// reserved under `incarnation`.
pub fn evaluation_batch_identity(
    incarnation: &str,
    automation: &str,
    first: i64,
    last: i64,
) -> String {
    let mut d = Digest::new("rustflow/history-evaluation-batch/v1\0");
    d.text(incarnation);
    d.text(automation);
    d.int(first);
    d.int(last);
    d.finish()
}

/// The file an evaluation batch is published as in a history archive.
pub fn evaluations_file_name(batch_id: &str) -> Option<String> {
    valid_digest(batch_id).then(|| format!("automation-evaluations-{}.json", &batch_id[7..]))
}

fn check_limit(limit: u32) -> StoreResult<()> {
    if (1..=MAX_EVALUATION_BATCH).contains(&limit) {
        Ok(())
    } else {
        Err(corrupt("evaluation batch limit out of range"))
    }
}

/// The open (unacknowledged) evaluation batch; at most one exists.
fn open_batch(session: &mut dyn Session) -> StoreResult<Option<EvaluationBatchRow>> {
    let mut open = partitions::open_evaluation_batches(session, 2)?;
    match open.len() {
        0 | 1 => Ok(open.pop()),
        _ => Err(corrupt("evaluation reservation: more than one open batch")),
    }
}

/// The first automation, by name, with a batch due under `limit`:
/// `(name, evaluation, exported_evaluation)`.
fn due(session: &mut dyn Session, limit: u32) -> StoreResult<Option<(String, i64, i64)>> {
    let live = AutomationState::LIVE
        .iter()
        .map(|state| format!("'{state}'"))
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!(
        "SELECT \"name\", \"evaluation\", \"exported_evaluation\" FROM @automation
         WHERE \"evaluation\" - \"exported_evaluation\" >= ?1
            OR (\"evaluation\" > \"exported_evaluation\" AND \"state\" NOT IN ({live}))
         ORDER BY \"name\" LIMIT 1"
    );
    let query = Statement {
        sql: render(&session.dialect(), &sql),
        columns: vec![Type::Text, Type::Int, Type::Int],
    };
    let Some(row) = session
        .query(&query, &[Param::Int(i64::from(limit))])?
        .pop()
    else {
        return Ok(None);
    };
    let mut c = Cells::new(row);
    Ok(Some((c.text()?, c.int()?, c.int()?)))
}

/// Whether a [`reserve_evaluations`] with `limit` would return a batch: one
/// is open, or an automation has one due. Reads only.
pub fn pending_evaluations(session: &mut dyn Session, limit: u32) -> StoreResult<bool> {
    check_limit(limit)?;
    deployment(session)?;
    Ok(open_batch(session)?.is_some() || due(session, limit)?.is_some())
}

/// In a write session: resume the one unacknowledged batch, or reserve the
/// next `limit` evaluations above the watermark of the first automation
/// (by name) that has a batch due. `Ok(None)` when none is due.
pub fn reserve_evaluations(
    session: &mut dyn Session,
    limit: u32,
) -> StoreResult<Option<EvaluationBatchRow>> {
    check_limit(limit)?;
    let deployment = deployment(session)?;
    session.exclusive(HISTORY_EVALUATIONS_LOCK)?;
    if let Some(open) = open_batch(session)? {
        return Ok(Some(open));
    }
    let Some((automation, evaluation, exported)) = due(session, limit)? else {
        return Ok(None);
    };
    let last = exported + (evaluation - exported).min(i64::from(limit));
    let incarnation = deployment.incarnation;
    let row = EvaluationBatchRow {
        batch: evaluation_batch_identity(&incarnation, &automation, exported, last),
        automation,
        first_evaluation: exported,
        last_evaluation: last,
        incarnation,
        reserved_at_ms: session.now_ms()?,
        manifest_sha256: None,
        manifest_size: None,
    };
    partitions::apply(
        session,
        &PartitionMutation::InsertEvaluationBatch(row.clone()),
    )?;
    Ok(Some(row))
}

/// The evaluation rows of `batch`'s range, in evaluation order: what the
/// publisher renders.
pub fn batch_evaluations(
    session: &mut dyn Session,
    batch: &EvaluationBatchRow,
) -> StoreResult<Vec<AutomationEvaluationRow>> {
    let width = u32::try_from(batch.last_evaluation - batch.first_evaluation)
        .ok()
        .filter(|width| (1..=MAX_EVALUATION_BATCH).contains(width))
        .ok_or_else(|| corrupt("evaluation batch width"))?;
    let mut rows = evaluation_rows(
        session,
        &batch.automation,
        Some(batch.first_evaluation),
        width,
    )?;
    rows.retain(|row| row.evaluation <= batch.last_evaluation);
    Ok(rows)
}

/// In a write session: record the pin of the published file of `batch`
/// and move its automation's `exported_evaluation` to the batch's last
/// evaluation, together and idempotently. A pin, once recorded, never
/// changes. An automation removed meanwhile has no watermark to move.
pub fn acknowledge_evaluations(
    session: &mut dyn Session,
    batch: &str,
    pin: &HistoryRunsPin,
) -> StoreResult<()> {
    if !valid_digest(batch) || !valid_digest(&pin.sha256) {
        return Err(corrupt("acknowledgement is not a digest"));
    }
    deployment(session)?;
    session.exclusive(HISTORY_EVALUATIONS_LOCK)?;
    let stored = partitions::evaluation_batch(session, batch)?
        .ok_or_else(|| corrupt("acknowledged evaluation batch was never reserved"))?;
    let size = i64::try_from(pin.size).map_err(|_| corrupt("manifest size"))?;
    match (&stored.manifest_sha256, stored.manifest_size) {
        (Some(sha256), Some(stored_size)) if *sha256 == pin.sha256 && stored_size == size => {
            return Ok(());
        }
        (Some(_), _) => {
            return Err(StoreError::Conflict(
                "history evaluation batch was acknowledged with another manifest".into(),
            ));
        }
        (None, _) => {}
    }
    partitions::apply(
        session,
        &PartitionMutation::AcknowledgeEvaluationBatch {
            batch: batch.to_owned(),
            manifest_sha256: pin.sha256.clone(),
            manifest_size: size,
        },
    )?;
    if partitions::evaluation_export(session, &stored.automation)?.is_some() {
        partitions::apply(
            session,
            &PartitionMutation::SetExportedEvaluation {
                automation: stored.automation,
                expect: stored.first_evaluation,
                exported: stored.last_evaluation,
            },
        )?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_batch_identity_covers_incarnation_automation_and_range() {
        let id = evaluation_batch_identity("inc", "nightly", 0, 2);
        assert_eq!(id, evaluation_batch_identity("inc", "nightly", 0, 2));
        for other in [
            evaluation_batch_identity("other", "nightly", 0, 2),
            evaluation_batch_identity("inc", "hourly", 0, 2),
            evaluation_batch_identity("inc", "nightly", 1, 2),
            evaluation_batch_identity("inc", "nightly", 0, 3),
        ] {
            assert_ne!(id, other);
        }
        assert_eq!(
            evaluations_file_name(&id).unwrap(),
            format!("automation-evaluations-{}.json", &id[7..])
        );
        assert_eq!(evaluations_file_name("nightly"), None);
    }
}
