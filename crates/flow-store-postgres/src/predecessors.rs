//! Same-revision control gates over immutable acceptance records.

use super::*;
use flow_model::preview_submission::TerminalRule;
use flow_store::native_task::local_preview::{NAMESPACE, output_contract};

impl PostgresTasks {
    /// Submit after already registered tasks in the same run and revision.
    /// The complete edge set is immutable, including on a submit replay.
    pub fn submit_after(
        &mut self,
        invocation: &Invocation,
        placement: Option<&TaskPlacement>,
        tasks: &[String],
    ) -> Result<(), Error> {
        let bytes = placement
            .map(TaskPlacement::encode_for_submit)
            .transpose()?;
        self.submit_bound(invocation, bytes.as_deref(), tasks, None, None, None)
    }
}

pub(super) fn successful(
    tx: &mut impl TransactionSql,
    id: &InvocationId,
    tasks: &[String],
) -> Result<Option<Vec<PredecessorEvidence>>, Error> {
    if tasks.is_empty() {
        return Ok(Some(vec![]));
    }
    if canonical_predecessors(id, tasks).as_deref() != Some(tasks) {
        return Err(Error::Invariant);
    }
    let rows = tx.query(
        "SELECT task, commit_id, outcome FROM flow_native_v1.acceptance
         WHERE run = $1 AND revision = $2 AND task = ANY($3) AND succeeded ORDER BY task",
        &[&id.run, &id.revision, &tasks],
    )?;
    if rows.len() != tasks.len() {
        return Ok(None);
    }
    rows.into_iter()
        .zip(tasks)
        .map(|(row, expected)| {
            let evidence = PredecessorEvidence {
                task: row.get(0),
                commit: row.get(1),
                outcome: row.get(2),
            };
            if &evidence.task != expected
                || !valid_key(&evidence.commit)
                || !valid_digest(&evidence.outcome)
            {
                return Err(Error::Invariant);
            }
            Ok(evidence)
        })
        .collect::<Result<_, _>>()
        .map(Some)
}

pub(super) fn has_controls(tx: &mut impl TransactionSql) -> Result<bool, Error> {
    Ok(tx
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM flow_native_v1.preview_all_done)",
            &[],
        )?
        .try_get(0)?)
}

pub(super) fn terminal(
    tx: &mut impl TransactionSql,
    id: &InvocationId,
    tasks: &[String],
) -> Result<Option<Vec<PredecessorEvidence>>, Error> {
    let rule = tx.query_one(
        "SELECT rule FROM flow_native_v1.preview_all_done WHERE (run, revision, task) = ($1, $2, $3)",
        &[&id.run, &id.revision, &id.task],
    )?.try_get(0)?;
    let rule = TerminalRule::from_code(rule).ok_or(Error::Invariant)?;
    if !rule.valid_parent_count(tasks.len())
        || canonical_predecessors(id, tasks).as_deref() != Some(tasks)
    {
        return Err(Error::Invariant);
    }
    let rows = tx.query(
        include_str!("control_predecessors.sql"),
        &[&id.run, &id.revision, &tasks, &output_contract()],
    )?;
    let mut evidence = Vec::with_capacity(tasks.len());
    let mut matched = true;
    let mut parents = rows.into_iter().peekable();
    for task in tasks {
        let Some(row) = parents.next_if(|row| row.get::<_, &str>(2) == task) else {
            continue;
        };
        let bytes: Option<&[u8]> = row.try_get(10)?;
        let outcome: &str = row.try_get(9)?;
        if row.try_get::<_, bool>(11)? != bytes.is_some() {
            return Err(Error::Invariant);
        }
        let bundle = bytes
            .map(|bytes| bundle::decode_bytes(bytes, outcome, NAMESPACE))
            .transpose()?;
        let completion = receipt(row, NAMESPACE).completion;
        checkpoint::validate_preview_inline(
            &completion.fence.deployment,
            &completion,
            bundle.as_ref(),
        )
        .map_err(|_| Error::Invariant)?;
        matched &= rule.accepts(completion.status == OutcomeStatus::Succeeded);
        evidence.push(PredecessorEvidence {
            task: task.clone(),
            commit: completion.commit,
            outcome: completion.outcome,
        });
    }
    if parents.next().is_some() {
        return Err(Error::Invariant);
    }
    Ok((matched && evidence.len() == tasks.len()).then_some(evidence))
}
