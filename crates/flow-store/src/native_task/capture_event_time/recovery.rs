//! Passive recovery of the one owned landing and its settled source history.
use super::*;
use crate::path::Root;
use flow_model::native_task::Deployment;
use std::io;

pub(in crate::native_task) struct RestorableCapture {
    output: NativeMaterialization,
    evidence: StoredEvidence,
}

/// Read the same exact acceptance proof as stopped inspection. Only a
/// settled manual capture and completed-empty successors belong to this route.
pub(in crate::native_task) fn read_recovery_history(
    conn: &Connection,
    deployment: &Deployment,
) -> Result<RestorableCapture> {
    let settled: bool = conn.query_row(
        "SELECT NOT EXISTS (SELECT 1 FROM trigger_evaluation)
          AND NOT EXISTS (SELECT 1 FROM daily_schedule_registration)
          AND NOT EXISTS (SELECT 1 FROM catalog_task_cut)
          AND NOT EXISTS (SELECT 1 FROM worker_checkpoint)
          AND NOT EXISTS (
              SELECT 1 FROM invocation i LEFT JOIN accepted a USING (run, revision, task)
                LEFT JOIN source_capture c USING (commit_id)
               WHERE a.commit_id IS NULL OR c.source IS NOT ?1 OR i.run != ?2
                  OR a.commit_id != (?2 || ':' || i.revision) OR a.reconciled != 0
                  OR NOT (
                      (c.revision = 1 AND i.task = ?3 AND a.freshness_v1_reference IS NOT NULL
                       AND c.batch_digest IS NOT NULL AND i.capture_contract IS i.revision)
                      OR
                      (c.revision > 1 AND i.task = 'poll' AND a.freshness_v1_reference IS NULL
                       AND c.batch_digest IS NULL AND i.definition = ?4 AND i.output_contract = i.revision)
                  )
          )",
        params![SOURCE, RUN, TASK, blob_digest(RUN.as_bytes())],
        |row| row.get(0),
    )?;
    if !settled {
        return Err(Rejection::Conflict.into());
    }
    let contract = EmptyCapture::contract_for(SOURCE, 0).ok_or(CommandError::Format)?;
    let commit = format!("{RUN}:{contract}");
    let (batch, receipt) =
        SqliteTaskStore::select_capture_landing_at(conn, deployment, SOURCE, 1, &commit)?;
    let LandingProof { output, attachment } =
        SqliteTaskStore::read_prefix_attachment_at(conn, &batch.capture, &receipt)?;
    let evidence = attachment.ok_or(CommandError::Format)?.evidence;
    super::super::restore::validate_attested_capture_preview_history(conn)?;
    Ok(RestorableCapture { output, evidence })
}

impl RestorableCapture {
    /// Use only provisioned, exact local objects at the destination. We
    /// publish the database alone, after all four objects and their roots
    /// have been checked; there is no multi-object install or rollback.
    pub(in crate::native_task) fn verify(
        &self,
        database: &Path,
        supplied_cas: Option<&LocalArtifacts>,
        durable: bool,
    ) -> Result<()> {
        let missing = CommandError::Artifact(Error("ARTIFACT_UNAVAILABLE"));
        let supplied_cas = supplied_cas.ok_or(missing)?;
        let root = capture_hold_root(database)?;
        let parent = Root::open(root, false).map_err(CommandError::Artifact)?;
        let namespace = &self.evidence.reference.accepted.fence.deployment.namespace;
        let cas =
            LocalArtifacts::open(&root.join("cas"), namespace).map_err(CommandError::Artifact)?;
        if !cas
            .same_namespace(supplied_cas)
            .map_err(CommandError::Artifact)?
        {
            return Err(Rejection::Conflict.into());
        }
        let deadline = Instant::now() + std::time::Duration::from_secs(30);
        self.evidence
            .assess(root, &self.output, deadline, durable)
            .map_err(CommandError::Artifact)?;
        let landing = &self.output.artifact;
        if durable {
            cas.verify_durable(landing, LIMIT as u64, deadline)
                .map_err(CommandError::Artifact)?;
            parent.sync().map_err(CommandError::Artifact)?;
        } else {
            cas.copy_verified(landing, io::sink(), LIMIT as u64, deadline)
                .map_err(CommandError::Artifact)?;
        }
        Ok(())
    }
}
