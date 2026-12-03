//! Immutable intermediate state for plain retry-safe dispatch. Not a source
//! cursor, accepted outcome, authorization to dispatch, or proof of effects.

use super::*;
use flow_model::{artifact_ref::ArtifactRef, result_bundle::ResultBundle};
use flow_store::{
    artifact_verification::{S3VersionReader, verify_configured_s3_version},
    native_task::local_preview::{NAMESPACE, RUN},
    worker_checkpoint::{MAX_CHECKPOINT_BYTES, WorkerCheckpointPin, WorkerCheckpointReads},
};
use std::time::Instant;

impl PostgresTasks {
    /// Pin one durable version written by the live first attempt. The trusted
    /// deployment supplies the version reader; object I/O never holds SQL locks.
    /// Exact replay acknowledges the original pin in its active incarnation,
    /// even after the attempt ended. It grants no live writer authority.
    pub fn commit_worker_checkpoint(
        &mut self,
        fence: &Fence,
        artifact: &ArtifactRef,
        reader: &impl S3VersionReader,
        deadline: Instant,
    ) -> Result<WorkerCheckpointPin, Error> {
        self.check_checkpoint_fence(fence)?;
        validate(
            artifact.workspace_id() == self.deployment.namespace && artifact.s3_object().is_some(),
        )?;
        if artifact.byte_count() > MAX_CHECKPOINT_BYTES {
            return Err(Error::Artifact(flow_model::Error("RESOURCE_LIMIT")));
        }

        let requested = WorkerCheckpointPin {
            writer: fence.clone(),
            artifact: artifact.clone(),
        };
        if let Some(prior) = self.command(|tx| prepare(tx, &requested))? {
            return Ok(prior);
        }
        verify_configured_s3_version(reader, artifact, MAX_CHECKPOINT_BYTES, deadline)
            .map_err(Error::Artifact)?;
        let bytes = artifact.canonical_bytes().map_err(Error::Artifact)?;
        self.command(|tx| {
            // A competing pin, completion, expiry or change of authority may
            // have won while verification was outside the control transaction.
            if let Some(prior) = prepare(tx, &requested)? {
                return Ok(prior);
            }
            if Instant::now() >= deadline {
                return Err(Error::Artifact(flow_model::Error("ARTIFACT_DEADLINE")));
            }
            let [run, revision, task] = params(&fence.invocation);
            tx.execute(
                "INSERT INTO flow_native_v1.worker_checkpoint
                   (run, revision, task, attempt, worker, incarnation, artifact)
                 VALUES ($1, $2, $3, $4, $5, $6, $7)",
                &[
                    run,
                    revision,
                    task,
                    &fence.attempt,
                    &fence.worker_incarnation,
                    &fence.deployment.incarnation,
                    &bytes,
                ],
            )?;
            Ok(requested)
        })
    }

    fn check_checkpoint_fence(&self, fence: &Fence) -> Result<(), Error> {
        validate(valid_fence(fence))?;
        if fence.deployment != self.deployment {
            return Err(Rejection::Stale.into());
        }
        Ok(())
    }
}

impl WorkerCheckpointReads for PostgresTasks {
    fn checkpoint_for_fence(
        &mut self,
        fence: &Fence,
    ) -> Result<Option<WorkerCheckpointPin>, Error> {
        self.check_checkpoint_fence(fence)?;
        self.command(|tx| {
            let invocation = lock_invocation(tx, &fence.invocation)?;
            require_live_route(tx, invocation.as_ref(), fence)?;
            read_pin(tx, &self.deployment, &fence.invocation)
        })
    }

    fn lookup_worker_checkpoint(
        &self,
        id: &InvocationId,
    ) -> Result<Option<WorkerCheckpointPin>, Error> {
        validate(id.is_valid())?;
        self.inspect(|tx| read_pin(tx, &self.deployment, id))
    }

    fn lookup_bundle(&self, commit: &str) -> Result<Option<ResultBundle>, Error> {
        PostgresTasks::lookup_bundle(self, commit)
    }
}

fn prepare(
    tx: &mut Transaction<'_>,
    requested: &WorkerCheckpointPin,
) -> Result<Option<WorkerCheckpointPin>, Error> {
    let fence = &requested.writer;
    let invocation = lock_invocation(tx, &fence.invocation)?;
    if let Some(prior) = read_pin(tx, &fence.deployment, &fence.invocation)? {
        if prior.writer != *fence {
            return Err(Rejection::Stale.into());
        }
        if prior.artifact != requested.artifact {
            return Err(Rejection::Conflict.into());
        }
        return Ok(Some(prior));
    }
    if fence.epoch != 1 {
        return Err(Rejection::Stale.into());
    }
    require_live_route(tx, invocation.as_ref(), fence)?;
    Ok(None)
}

fn require_live_route(
    tx: &mut Transaction<'_>,
    invocation: Option<&LockedInvocation>,
    fence: &Fence,
) -> Result<(), Error> {
    active_fence(tx, invocation, fence)?;
    if !supported_route(tx, fence)? {
        return Err(Rejection::Conflict.into());
    }
    Ok(())
}

fn supported_route(tx: &mut Transaction<'_>, writer: &Fence) -> Result<bool, Error> {
    let id = &writer.invocation;
    if writer.deployment.namespace == NAMESPACE
        || id.run == RUN
        || id.run == preview_materialization::RUN
        || id
            .run
            .starts_with(flow_model::native_task::TRIGGER_RUN_PREFIX)
        || local_preview::has_marker(tx)?
    {
        return Ok(false);
    }
    let [run, revision, task] = params(id);
    Ok(tx.query_opt(
        "SELECT i.output_contract FROM flow_native_v1.invocation i
         JOIN flow_native_v1.attempt a USING (run,revision,task)
         WHERE (i.run,i.revision,i.task) = ($1,$2,$3) AND a.id = $4 AND a.epoch = $5
           AND i.retry_safe AND i.placement IS NULL AND i.scope_count = 0
           AND i.ordinary_retry_delay_ms IS NULL AND i.required_outputs IS NULL
           AND i.capture_contract IS NULL AND i.consumption_contract IS NULL
           AND i.protected_binding IS NULL AND i.protected_consumption IS NULL
           AND NOT i.gated_dispatch AND NOT i.once_only
           AND a.placement_revision IS NULL AND a.dispatch_gate IS NULL
           AND a.state <> 'retry_scheduled'
           AND NOT EXISTS (SELECT 1 FROM flow_native_v1.declared_write d WHERE (d.run,d.revision,d.task) = ($1,$2,$3))
           AND NOT EXISTS (SELECT 1 FROM flow_native_v1.write_reservation r WHERE (r.run,r.revision,r.task) = ($1,$2,$3))
           AND NOT EXISTS (SELECT 1 FROM flow_native_v1.acceptance c WHERE (c.run,c.revision,c.task) = ($1,$2,$3)
                           AND (c.captured OR c.consumption IS NOT NULL OR c.reconciled))",
        &[run, revision, task, &writer.attempt, &writer.epoch],
    )?.map(|row| {
        let contract: &str = row.try_get(0)?;
        Ok::<_, Error>(valid_digest(contract) && !materialization::is_late_pin(contract))
    }).transpose()?.unwrap_or(false))
}

pub(super) fn has_pin(tx: &mut impl TransactionSql, id: &InvocationId) -> Result<bool, Error> {
    Ok(tx
        .query_opt(
            "SELECT 1 FROM flow_native_v1.worker_checkpoint WHERE (run,revision,task) = ($1,$2,$3)",
            &params(id),
        )?
        .is_some())
}

fn read_pin(
    tx: &mut Transaction<'_>,
    deployment: &Deployment,
    id: &InvocationId,
) -> Result<Option<WorkerCheckpointPin>, Error> {
    let Some(row) = tx.query_opt(
        "SELECT p.attempt, p.worker, p.incarnation, p.artifact, a.epoch, a.worker, w.deployment
         FROM flow_native_v1.worker_checkpoint p
         LEFT JOIN flow_native_v1.attempt a ON (a.run,a.revision,a.task,a.id) = (p.run,p.revision,p.task,p.attempt)
         LEFT JOIN flow_native_v1.worker w ON w.incarnation = a.worker
         WHERE (p.run,p.revision,p.task) = ($1,$2,$3)",
        &params(id),
    )? else { return Ok(None); };
    let writer = Fence {
        invocation: id.clone(),
        attempt: row.try_get(0)?,
        worker_incarnation: row.try_get(1)?,
        deployment: Deployment {
            namespace: deployment.namespace.clone(),
            incarnation: row.try_get(2)?,
        },
        epoch: 1,
    };
    let bytes: &[u8] = row.try_get(3)?;
    let artifact = ArtifactRef::parse(bytes).map_err(|_| Error::Invariant)?;
    if !valid_fence(&writer)
        || row.try_get::<_, Option<i64>>(4)? != Some(1)
        || row.try_get::<_, Option<&str>>(5)? != Some(writer.worker_incarnation.as_str())
        || row.try_get::<_, Option<&str>>(6)? != Some(writer.deployment.incarnation.as_str())
        || artifact.workspace_id() != deployment.namespace
        || artifact.byte_count() > MAX_CHECKPOINT_BYTES
        || artifact.s3_object().is_none()
        || artifact.canonical_bytes().map_err(|_| Error::Invariant)? != bytes
        || !supported_route(tx, &writer)?
    {
        return Err(Error::Invariant);
    }
    Ok(Some(WorkerCheckpointPin { writer, artifact }))
}

pub(super) fn validate_history(
    tx: &mut Transaction<'_>,
    deployment: &Deployment,
) -> Result<(), Error> {
    tx.batch_execute(
        "DECLARE restored_worker_checkpoints NO SCROLL CURSOR FOR
        SELECT run, revision, task FROM flow_native_v1.worker_checkpoint",
    )?;
    loop {
        let rows = tx.query("FETCH FORWARD 64 FROM restored_worker_checkpoints", &[])?;
        if rows.is_empty() {
            break;
        }
        for row in rows {
            read_pin(tx, deployment, &invocation_id(&row))?.ok_or(Error::Invariant)?;
        }
    }
    tx.batch_execute("CLOSE restored_worker_checkpoints")?;
    Ok(())
}
