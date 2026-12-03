//! Same-revision required-success gates over immutable acceptance records.

use super::*;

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
