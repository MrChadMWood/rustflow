//! History-only observations: no declaration, reservation or promotion authority.
use super::*;
use flow_model::result_bundle::{
    Coverage, OutputEvidence, ResultBundle, late_reported_output_contract,
};

pub(super) fn is_pin(digest: &str) -> bool {
    static PIN: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    digest == PIN.get_or_init(late_reported_output_contract)
}

pub(super) fn local_report(bundle: &ResultBundle) -> Option<&[OutputEvidence]> {
    bundle.late_reported_materializations().filter(|outputs| {
        outputs.iter().all(|output| {
            matches!(&output.coverage, Coverage::LateReportedMaterialization { artifact, .. }
                if artifact.s3_object().is_none())
        })
    })
}

pub(super) fn valid_route(conn: &Connection, id: &InvocationId) -> Result<bool> {
    Ok(super::coverage::standalone_output_route(conn, id)?
        && conn.query_row(
            "SELECT scope_count = 0 AND required_outputs IS NULL
                AND NOT EXISTS (SELECT 1 FROM declared_write d
                    WHERE (d.run,d.revision,d.task) = (?1,?2,?3))
                AND NOT EXISTS (SELECT 1 FROM write_reservation r
                    WHERE (r.run,r.revision,r.task) = (?1,?2,?3))
             FROM invocation WHERE (run,revision,task) = (?1,?2,?3)",
            params![id.run, id.revision, id.task],
            |r| r.get::<_, bool>(0),
        )?)
}

pub(super) fn decode_retained(bytes: &[u8], digest: &str, namespace: &str) -> Result<ResultBundle> {
    let bundle = ResultBundle::parse(bytes).map_err(|_| CommandError::Format)?;
    if local_report(&bundle).is_none()
        || bundle.workspace() != namespace
        || bundle.canonical_bytes() != bytes
        || bundle.outcome_digest() != digest
    {
        return Err(CommandError::Format);
    }
    Ok(bundle)
}

impl SqliteTaskStore {
    /// Submit a standalone hold-on-loss task that reports observed scopes on
    /// success. This gives it no right to write or exclude a managed writer.
    pub fn submit_late_reported_materializations(&mut self, invocation: &Invocation) -> Result<()> {
        require(is_pin(&invocation.output_contract))?;
        self.submit_bound(
            invocation,
            None,
            &[],
            None,
            None,
            Some(super::placement::CompletionPin::LateReport),
        )
    }

    /// Accept attributed history after verifying the exact durable local
    /// references outside the writer transaction. This publishes neither a
    /// managed materialization nor a generation, even for an overlapping scope.
    #[cfg(target_os = "linux")]
    pub fn complete_local_late_reported_materializations(
        &mut self,
        completion: &Completion,
        bundle: &ResultBundle,
        artifacts: &crate::native_artifacts::LocalArtifacts,
        byte_limit: u64,
        deadline: std::time::Instant,
    ) -> Result<Receipt> {
        require(
            valid_fence(&completion.fence)
                && valid_key(&completion.commit)
                && bundle.workspace() == self.deployment.namespace
                && bundle.status() == completion.status
                && bundle.outcome_digest() == completion.outcome
                && local_report(bundle).is_some(),
        )?;
        let replay = {
            let tx = self.conn.unchecked_transaction()?;
            require_active(&tx, &self.deployment)?;
            let replay = lookup(&tx, &self.deployment.namespace, &completion.commit)?.is_some();
            if !replay {
                active_deadline(&tx, &self.deployment, &completion.fence, now(&tx)?)?;
                super::coverage::validate_completion(
                    &tx,
                    completion,
                    Some(bundle),
                    &self.deployment.namespace,
                )?;
            }
            tx.commit()?;
            replay
        };
        if !replay {
            super::materialization::verify_local_outputs(bundle, artifacts, byte_limit, deadline)?;
        }
        self.complete_prepared(completion, Some(bundle), None)
    }

    /// Read the original receipt and canonical report in one snapshot. This
    /// works while inactive and does not verify present artifact availability.
    pub fn lookup_late_reported_materializations(
        &self,
        commit: &str,
    ) -> Result<Option<(Receipt, ResultBundle)>> {
        require(valid_key(commit))?;
        let tx = self.conn.unchecked_transaction()?;
        let namespace = &self.deployment.namespace;
        let Some(receipt) = lookup(&tx, namespace, commit)? else {
            return Ok(None);
        };
        let completion = &receipt.completion;
        let id = &completion.fence.invocation;
        if !is_pin(&super::coverage::read_digest(&tx, id)?) {
            return Ok(None);
        }
        if completion.status == OutcomeStatus::Failed {
            return Ok(None);
        }
        let bundle = self.read_bundle(&tx, commit)?.ok_or(CommandError::Format)?;
        tx.commit()?;
        Ok(Some((receipt, bundle)))
    }
}
