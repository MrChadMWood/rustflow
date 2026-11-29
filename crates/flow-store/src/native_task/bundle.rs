//! Fenced outcome acceptance and inline ordinary results. No artifact I/O.

use super::{
    CommandError, Completion, OutcomeStatus, Receipt, Rejection, Result, SqliteTaskStore,
    active_deadline, lookup, now, require, valid_digest, valid_fence, valid_key,
};
use flow_model::native_task::EmptyCapture;
use flow_model::result_bundle::{ProposedOutcome, ResultBundle, ReturnValue};
use rusqlite::{OptionalExtension, params};

fn inline_ordinary(bundle: &ResultBundle) -> bool {
    matches!(bundle.proposal(), ProposedOutcome::Succeeded {
        returned: Some(ReturnValue::Null | ReturnValue::Bool(false)), outputs, checks,
    } if outputs.is_empty() && checks.is_empty())
}

impl SqliteTaskStore {
    /// Accept an ordinary successful null/false result for a prebound invocation.
    /// The store namespace must be the bundle's stable workspace ID. The caller
    /// must not use this path for work requiring semantic publication or resource
    /// admission. Digest-only completion is a distinct request, not a replay.
    pub fn complete_bundle(
        &mut self,
        completion: &Completion,
        bundle: &ResultBundle,
    ) -> Result<Receipt> {
        require(
            inline_ordinary(bundle)
                && bundle.workspace() == self.deployment.namespace
                && bundle.status() == completion.status
                && bundle.outcome_digest() == completion.outcome,
        )?;
        self.complete_prepared(completion, Some(bundle.canonical_bytes()), None)
    }

    /// Read a verified canonical bundle by commit ID, including while inactive.
    /// None means no inline bundle was accepted under that ID; independent
    /// receipt lookup distinguishes an absent commit from a digest-only one.
    pub fn lookup_bundle(&self, commit: &str) -> Result<Option<ResultBundle>> {
        require(valid_key(commit))?;
        let stored: Option<(Vec<u8>, bool, String)> = self
            .conn
            .query_row(
                "SELECT bundle, succeeded, digest FROM accepted WHERE commit_id = ?1 AND bundle IS NOT NULL",
                [commit],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()?;
        let Some((bytes, succeeded, digest)) = stored else {
            return Ok(None);
        };
        let bundle = ResultBundle::parse(&bytes).map_err(|_| CommandError::Format)?;
        if !succeeded
            || !inline_ordinary(&bundle)
            || bundle.workspace() != self.deployment.namespace
            || bundle.canonical_bytes() != bytes
            || bundle.outcome_digest() != digest
        {
            return Err(CommandError::Format);
        }
        Ok(Some(bundle))
    }

    pub(super) fn complete_prepared(
        &mut self,
        completion: &Completion,
        bundle: Option<&[u8]>,
        capture: Option<&EmptyCapture>,
    ) -> Result<Receipt> {
        require(
            valid_fence(&completion.fence)
                && valid_key(&completion.commit)
                && valid_digest(&completion.outcome),
        )?;
        self.write(|tx, deployment| {
            if let Some(receipt) = lookup(tx, &deployment.namespace, &completion.commit)? {
                // Compare the full fenced command and the exact canonical bytes (or
                // their absence); a digest-only acceptance cannot later gain a bundle.
                if &receipt.completion != completion {
                    return Err(Rejection::Conflict.into());
                }
                let (stored, captured): (Option<Vec<u8>>, bool) = tx.query_row(
                    "SELECT bundle, captured FROM accepted WHERE commit_id = ?1",
                    [&completion.commit],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )?;
                let retained = super::checkpoint::lookup_capture(tx, &completion.commit)?;
                if captured != retained.is_some() {
                    return Err(CommandError::Format);
                }
                return if stored.as_deref() == bundle && retained.as_ref() == capture {
                    Ok(receipt)
                } else {
                    Err(Rejection::Conflict.into())
                };
            }
            let fence = &completion.fence;
            active_deadline(tx, deployment, fence, now(tx)?)?;
            let id = &fence.invocation;
            if let Some(capture) = capture {
                super::checkpoint::validate_advance(tx, id, capture)?;
            }
            // The accepted-row insert also appends the outbox event via the schema
            // trigger. Rollback leaves neither observable.
            tx.execute(
                "INSERT INTO accepted (commit_id, run, revision, task, epoch, succeeded, digest, bundle, captured)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                params![completion.commit, id.run, id.revision, id.task, fence.epoch,
                    completion.status == OutcomeStatus::Succeeded, completion.outcome, bundle, capture.is_some()],
            )?;
            if let Some(capture) = capture {
                super::checkpoint::record_advance(tx, &completion.commit, capture)?;
            }
            tx.execute("UPDATE attempt SET state = 'accepted' WHERE id = ?1", [&fence.attempt])?;
            tx.execute("UPDATE invocation SET state = 'accepted' WHERE (run, revision, task) = (?1, ?2, ?3)",
                params![id.run, id.revision, id.task])?;
            Ok(Receipt { completion: completion.clone() })
        })
    }
}
