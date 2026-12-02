//! Native pins for a dedicated, unconfigured ordinary preview using shared S3.

use super::*;
use flow_model::{
    ordinary_object::{ObjectCodec, ObjectFailure, ObjectPlan},
    preview_submission::{PreviewSubmission, validate_preview_plan},
    result_bundle::ResultBundle,
};
use flow_store::native_task::local_preview::{NAMESPACE, RUN, failed_outcome};

const MAX_PLAN_BYTES: usize = 65_536;
// A version ID can itself be 1024 bytes. This is a metadata bound, not an
// artifact payload limit, and does not widen the local preview's other routes.
pub(super) const MAX_BUNDLE_BYTES: i32 = 2048;

pub(super) struct RetainedPlan {
    pub revision: String,
    pub digest: String,
    pub objects: ObjectPlan,
    bytes: Vec<u8>,
}

impl PostgresTasks {
    /// Install a fresh ordinary graph with immutable output codec pins. Tasks
    /// absent from the map must return inline scalars; the others require an
    /// exact versioned S3 return through `complete_s3_bundle`. No placement,
    /// retry, restore, private CAS, or linked revisions on this route.
    pub fn submit_shared_object_plan(
        &mut self,
        tasks: &[PreviewSubmission<'_>],
        objects: &ObjectPlan,
    ) -> Result<(), Error> {
        let (digest, bytes) = validate_request(&self.deployment, tasks, objects)?;
        self.command(|tx| {
            local_preview::prepare_fresh_plan(tx, &self.deployment)?;
            if local_preview::has_link(tx)? || exists(tx)? {
                return Err(Rejection::Conflict.into());
            }
            local_preview::insert_plan(tx, tasks, &Default::default())?;
            tx.execute(
                "INSERT INTO flow_native_v1.preview_object_plan VALUES (true, $1, $2, $3)",
                &[&tasks[0].invocation.id.revision, &digest, &bytes],
            )?;
            Ok(())
        })
    }

    /// Verify exact retained graph and codec pins in one active snapshot.
    /// This does not register a worker, grant a fence, or read artifact bytes.
    pub fn verify_shared_object_plan(
        &self,
        tasks: &[PreviewSubmission<'_>],
        objects: &ObjectPlan,
    ) -> Result<(), Error> {
        let (digest, bytes) = validate_request(&self.deployment, tasks, objects)?;
        self.inspect_preview(|tx| {
            let plan = read(tx, &self.deployment)?.ok_or(Rejection::Conflict)?;
            if plan.revision != tasks[0].invocation.id.revision
                || plan.digest != digest
                || plan.bytes != bytes
                || local_preview::read_tasks_with_objects(tx, &self.deployment, None, Some(&plan))?
                    .len()
                    != tasks.len()
            {
                return Err(Rejection::Conflict.into());
            }
            for task in tasks {
                ordinary_retry::verify_preview_pins(
                    tx,
                    task.invocation,
                    task.predecessors,
                    None,
                    None,
                )?;
            }
            Ok(())
        })
    }
}

fn validate_request(
    deployment: &Deployment,
    tasks: &[PreviewSubmission<'_>],
    objects: &ObjectPlan,
) -> Result<(String, Vec<u8>), Error> {
    validate_preview_plan(tasks)?;
    validate(deployment.namespace == NAMESPACE && objects.is_valid())?;
    let digest = objects.digest();
    validate(tasks.iter().all(|task| {
        task.invocation.id.run == RUN
            && task.invocation.output_contract == digest
            && task.retry.is_none()
    }))?;
    validate(
        objects
            .outputs
            .keys()
            .all(|name| tasks.iter().any(|task| task.invocation.id.task == *name)),
    )?;
    let bytes = serde_json::to_vec(objects).map_err(|_| Rejection::Invalid)?;
    validate(bytes.len() <= MAX_PLAN_BYTES)?;
    Ok((digest, bytes))
}

pub(super) fn exists(tx: &mut Transaction<'_>) -> Result<bool, Error> {
    Ok(tx
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM flow_native_v1.preview_object_plan)",
            &[],
        )?
        .try_get(0)?)
}

pub(super) fn read(
    tx: &mut Transaction<'_>,
    deployment: &Deployment,
) -> Result<Option<RetainedPlan>, Error> {
    if deployment.namespace != NAMESPACE {
        return Ok(None);
    }
    let row = tx.query_opt(
        "SELECT revision, digest, CASE WHEN octet_length(plan) <= 65536 THEN plan END
         FROM flow_native_v1.preview_object_plan WHERE singleton",
        &[],
    )?;
    let Some(row) = row else { return Ok(None) };
    let revision: String = row.try_get(0)?;
    let digest: String = row.try_get(1)?;
    let bytes: Vec<u8> = row.try_get::<_, Option<_>>(2)?.ok_or(Error::Invariant)?;
    let objects: ObjectPlan = serde_json::from_slice(&bytes).map_err(|_| Error::Invariant)?;
    if !valid_digest(&revision)
        || !objects.is_valid()
        || objects.digest() != digest
        || serde_json::to_vec(&objects).map_err(|_| Error::Invariant)? != bytes
    {
        return Err(Error::Invariant);
    }
    Ok(Some(RetainedPlan {
        revision,
        digest,
        objects,
        bytes,
    }))
}

pub(super) fn matches_success(bundle: &ResultBundle, codec: Option<&ObjectCodec>) -> bool {
    bundle.workspace() == NAMESPACE
        && bundle.canonical_bytes().len() <= MAX_BUNDLE_BYTES as usize
        && match codec {
            None => bundle.is_inline_ordinary(),
            Some(codec) => bundle::s3_return(bundle).is_some_and(|reference| {
                reference.workspace_id() == NAMESPACE && reference.byte_count() <= codec.max_bytes
            }),
        }
}

pub(super) fn matches_failure(digest: &str) -> bool {
    digest == failed_outcome() || ObjectFailure::from_digest(digest).is_some()
}

impl RetainedPlan {
    pub(super) fn codec<'a>(
        &'a self,
        tx: &mut Transaction<'_>,
        locked: &LockedInvocation,
    ) -> Result<Option<&'a ObjectCodec>, Error> {
        let pins = &locked.invocation;
        if pins.id.run != RUN
            || pins.id.revision != self.revision
            || pins.definition != self.revision
            || pins.output_contract != self.digest
            || !locked.ordinary
            || locked.placement.is_some()
            || locked.retry.is_some()
            || !write_scope::matches_declaration(tx, &pins.id, None)?
        {
            return Err(Error::Invariant);
        }
        Ok(self.objects.outputs.get(&pins.id.task))
    }

    fn validate_result(
        &self,
        tx: &mut Transaction<'_>,
        invocation: &LockedInvocation,
        completion: &Completion,
        bundle: Option<&ResultBundle>,
        ordinary: bool,
    ) -> Result<(), Error> {
        let codec = self.codec(tx, invocation)?;
        if !ordinary
            || !match completion.status {
                OutcomeStatus::Succeeded => bundle.is_some_and(|bundle| {
                    matches_success(bundle, codec) && bundle.outcome_digest() == completion.outcome
                }),
                OutcomeStatus::Failed => bundle.is_none() && matches_failure(&completion.outcome),
            }
        {
            return Err(Rejection::Conflict.into());
        }
        Ok(())
    }
}

pub(super) fn validate_completion(
    tx: &mut Transaction<'_>,
    deployment: &Deployment,
    invocation: &LockedInvocation,
    completion: &Completion,
    bundle: Option<&ResultBundle>,
    ordinary: bool,
) -> Result<(), Error> {
    if let Some(plan) = read(tx, deployment)? {
        plan.validate_result(tx, invocation, completion, bundle, ordinary)?;
    }
    Ok(())
}

pub(super) fn validate_replay(
    tx: &mut Transaction<'_>,
    deployment: &Deployment,
    completion: &Completion,
    bundle: Option<&ResultBundle>,
    ordinary: bool,
) -> Result<(), Error> {
    if let Some(plan) = read(tx, deployment)? {
        let invocation =
            read_invocation(tx, &completion.fence.invocation, false)?.ok_or(Error::Invariant)?;
        plan.validate_result(tx, &invocation, completion, bundle, ordinary)
            .map_err(|error| match error {
                Error::Rejected(_) => Error::Invariant,
                other => other,
            })?;
    }
    Ok(())
}
