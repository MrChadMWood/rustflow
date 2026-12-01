//! A retained retry-safe worker checkpoint is neither a source cursor nor an outcome.

use super::*;
use crate::worker_checkpoint::{MAX_CHECKPOINT_BYTES, WorkerCheckpointPin, WorkerCheckpointReads};
use flow_model::{artifact_ref::ArtifactRef, result_bundle::ResultBundle};

impl SqliteTaskStore {
    /// Pin one durable local CAS object for a plain native RetrySafe invocation.
    /// Fresh writes require a live epoch-1 fence. An exact replay acknowledges
    /// the original pin without touching the CAS, even after lease loss, but
    /// only in that same active deployment incarnation. No outcome is accepted.
    /// The trusted CAS must be kept immutable and retained; SQL does not make
    /// object I/O atomic. Generic restore validates metadata, not these bytes,
    /// and preserves (rather than reauthorizes) the original writer.
    #[cfg(target_os = "linux")]
    pub fn commit_worker_checkpoint(
        &mut self,
        fence: &Fence,
        artifact: &ArtifactRef,
        artifacts: &crate::native_artifacts::LocalArtifacts,
        deadline: std::time::Instant,
    ) -> Result<WorkerCheckpointPin> {
        require(valid_fence(fence) && valid_artifact(&self.deployment.namespace, artifact))?;
        {
            let tx = self.conn.unchecked_transaction()?;
            require_active(&tx, &self.deployment)?;
            let prior = preflight(&tx, &self.deployment, fence, artifact)?;
            tx.commit()?;
            if let Some(pin) = prior {
                return Ok(pin);
            }
        }

        let bytes = artifact.canonical_bytes().map_err(CommandError::Artifact)?;
        artifacts
            .verify_durable(artifact, MAX_CHECKPOINT_BYTES, deadline)
            .map_err(CommandError::Artifact)?;
        self.write(|tx, deployment| {
            if let Some(pin) = preflight(tx, deployment, fence, artifact)? {
                return Ok(pin);
            }
            if std::time::Instant::now() >= deadline {
                return Err(CommandError::Artifact(flow_model::Error(
                    "ARTIFACT_DEADLINE",
                )));
            }
            let id = &fence.invocation;
            tx.execute(
                "INSERT INTO worker_checkpoint (run, revision, task, epoch, artifact)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                params![id.run, id.revision, id.task, fence.epoch, bytes],
            )?;
            Ok(WorkerCheckpointPin {
                writer: fence.clone(),
                artifact: artifact.clone(),
            })
        })
    }
}

impl WorkerCheckpointReads for SqliteTaskStore {
    fn checkpoint_for_fence(&mut self, fence: &Fence) -> Result<Option<WorkerCheckpointPin>> {
        require(valid_fence(fence))?;
        let tx = self.conn.unchecked_transaction()?;
        require_active(&tx, &self.deployment)?;
        live_route(&tx, &self.deployment, fence)?;
        let pin = read_pin(&tx, &self.deployment.namespace, &fence.invocation)?;
        tx.commit()?;
        Ok(pin)
    }

    fn lookup_worker_checkpoint(&self, id: &InvocationId) -> Result<Option<WorkerCheckpointPin>> {
        require(id.is_valid())?;
        let tx = self.conn.unchecked_transaction()?;
        let pin = read_pin(&tx, &self.deployment.namespace, id)?;
        tx.commit()?;
        Ok(pin)
    }

    fn lookup_bundle(&self, commit: &str) -> Result<Option<ResultBundle>> {
        SqliteTaskStore::lookup_bundle(self, commit)
    }
}

#[cfg(target_os = "linux")]
fn preflight(
    tx: &Connection,
    deployment: &Deployment,
    fence: &Fence,
    artifact: &ArtifactRef,
) -> Result<Option<WorkerCheckpointPin>> {
    if &fence.deployment != deployment {
        return Err(Rejection::Stale.into());
    }
    if let Some(pin) = read_pin(tx, &deployment.namespace, &fence.invocation)? {
        if pin.writer == *fence && pin.artifact == *artifact {
            return Ok(Some(pin));
        }
        return Err(Rejection::Conflict.into());
    }
    live_route(tx, deployment, fence)?;
    require(fence.epoch == 1)?;
    Ok(None)
}

fn live_route(tx: &Connection, deployment: &Deployment, fence: &Fence) -> Result<()> {
    active_deadline(tx, deployment, fence, now(tx)?)?;
    require(plain_route(
        tx,
        &deployment.namespace,
        &fence.invocation,
        fence.epoch,
    )?)
}

fn plain_route(tx: &Connection, namespace: &str, id: &InvocationId, epoch: i64) -> Result<bool> {
    #[cfg(target_os = "linux")]
    if namespace == super::local_preview::NAMESPACE
        || matches!(
            id.run.as_str(),
            super::local_preview::RUN | super::preview_materialization::RUN
        )
    {
        return Ok(false);
    }
    #[cfg(not(target_os = "linux"))]
    let _ = namespace;
    let Some(stored) = read_invocation(tx, id)? else {
        return Ok(false);
    };
    if stored.invocation.loss_policy != LossPolicy::RetrySafe
        || stored.placement.is_some()
        || stored.retry.is_some()
        || super::late_report::is_pin(&stored.invocation.output_contract)
    {
        return Ok(false);
    }
    Ok(tx.query_row(
        "SELECT i.scope_count = 0 AND i.required_outputs IS NULL
            AND i.capture_contract IS NULL AND i.protected_binding IS NULL
            AND i.consumption_contract IS NULL AND i.protected_consumption IS NULL
            AND i.once_only = 0 AND i.gated_dispatch = 0 AND i.gated_recipe IS NULL
            AND i.combined_plan IS NULL AND i.preview_materialization_assets IS NULL
            AND a.placement_revision IS NULL AND a.dispatch_gate IS NULL AND a.state != 'retry_failed'
            AND NOT EXISTS (SELECT 1 FROM declared_write WHERE (run,revision,task) = (?1,?2,?3))
            AND NOT EXISTS (SELECT 1 FROM write_reservation WHERE (run,revision,task) = (?1,?2,?3))
            AND NOT EXISTS (SELECT 1 FROM accepted WHERE (run,revision,task) = (?1,?2,?3) AND captured = 1)
         FROM invocation i JOIN attempt a USING (run,revision,task)
         WHERE (i.run,i.revision,i.task,a.epoch) = (?1,?2,?3,?4)",
        params![id.run, id.revision, id.task, epoch],
        |row| row.get(0),
    ).optional()?.unwrap_or(false))
}

fn valid_artifact(namespace: &str, artifact: &ArtifactRef) -> bool {
    artifact.workspace_id() == namespace
        && artifact.s3_object().is_none()
        && artifact.byte_count() <= MAX_CHECKPOINT_BYTES
}

fn read_pin(
    tx: &Connection,
    namespace: &str,
    id: &InvocationId,
) -> Result<Option<WorkerCheckpointPin>> {
    let retained = tx
        .query_row(
            "SELECT c.epoch,a.id,a.deployment,a.worker,c.artifact,
             a.deployment = w.deployment AND h.incarnation IS NOT NULL
         FROM worker_checkpoint c
         LEFT JOIN attempt a USING (run,revision,task,epoch)
         LEFT JOIN worker w ON a.worker = w.incarnation
         LEFT JOIN deployment_history h ON a.deployment = h.incarnation
         WHERE (c.run,c.revision,c.task) = (?1,?2,?3)",
            params![id.run, id.revision, id.task],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get::<_, Vec<u8>>(4)?,
                    row.get::<_, Option<bool>>(5)?,
                ))
            },
        )
        .optional()?;
    let Some((epoch, attempt, incarnation, worker_incarnation, bytes, known_writer)) = retained
    else {
        return Ok(None);
    };
    let writer = Fence {
        deployment: Deployment {
            namespace: namespace.to_owned(),
            incarnation,
        },
        invocation: id.clone(),
        epoch,
        attempt,
        worker_incarnation,
    };
    let artifact = ArtifactRef::parse(&bytes).map_err(|_| CommandError::Format)?;
    if epoch != 1
        || known_writer != Some(true)
        || !valid_fence(&writer)
        || !valid_artifact(namespace, &artifact)
        || artifact
            .canonical_bytes()
            .map_err(|_| CommandError::Format)?
            != bytes
        || !plain_route(tx, namespace, id, epoch)?
    {
        return Err(CommandError::Format);
    }
    Ok(Some(WorkerCheckpointPin { writer, artifact }))
}

#[cfg(target_os = "linux")]
pub(super) fn validate_history(tx: &Connection, namespace: &str) -> Result<()> {
    let mut query = tx.prepare("SELECT run,revision,task FROM worker_checkpoint")?;
    for id in query.query_map([], read_id)? {
        if read_pin(tx, namespace, &id?)?.is_none() {
            return Err(CommandError::Format);
        }
    }
    Ok(())
}

pub(super) fn has_pin(tx: &Connection, id: &InvocationId) -> Result<bool> {
    Ok(tx.query_row(
        "SELECT EXISTS (SELECT 1 FROM worker_checkpoint WHERE (run,revision,task) = (?1,?2,?3))",
        params![id.run, id.revision, id.task],
        |row| row.get(0),
    )?)
}

#[cfg(all(test, target_os = "linux"))]
mod tests;
