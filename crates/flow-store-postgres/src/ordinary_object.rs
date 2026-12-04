//! Native pins for a dedicated, unconfigured ordinary preview using shared S3.

use super::*;
use flow_model::{
    ordinary_object::{ObjectCodec, ObjectFailure, ObjectPlan},
    preview_submission::{PreviewSubmission, validate_preview_plan},
    result_bundle::ResultBundle,
};
use flow_store::native_task::local_preview::{NAMESPACE, RUN, failed_outcome};
use std::collections::BTreeMap;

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
        self.submit_shared_object_plan_with_deadlines(tasks, objects, &BTreeMap::new())
    }

    /// Install a fresh shared object/scalar graph with optional immutable,
    /// per-task absolute Unix-ms cutoffs. Missing keys retain unbounded task
    /// authority (still subject to renewable leases). Past cutoffs are valid
    /// pins but do not authorize new dispatches.
    pub fn submit_shared_object_plan_with_deadlines(
        &mut self,
        tasks: &[PreviewSubmission<'_>],
        objects: &ObjectPlan,
        deadlines: &BTreeMap<String, i64>,
    ) -> Result<(), Error> {
        let plan = NewSharedPlan::validate(&self.deployment, tasks, objects, deadlines)?;
        self.command(|tx| plan.install(tx))
    }

    /// Verify exact retained graph and codec pins in one active snapshot.
    /// This does not register a worker, grant a fence, or read artifact bytes.
    pub fn verify_shared_object_plan(
        &self,
        tasks: &[PreviewSubmission<'_>],
        objects: &ObjectPlan,
    ) -> Result<(), Error> {
        self.verify_shared_object_plan_with_deadlines(tasks, objects, &BTreeMap::new())
    }

    /// Compare the retained graph, codecs, and exact cutoff presence and values.
    /// Time passing does not change the outcome of this metadata verification.
    pub fn verify_shared_object_plan_with_deadlines(
        &self,
        tasks: &[PreviewSubmission<'_>],
        objects: &ObjectPlan,
        deadlines: &BTreeMap<String, i64>,
    ) -> Result<(), Error> {
        let (digest, bytes) = validate_request(&self.deployment, tasks, objects, deadlines)?;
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
                ordinary_retry::verify_preview_pins_with_cutoff(
                    tx,
                    task.invocation,
                    task.predecessors,
                    None,
                    None,
                    deadlines.get(&task.invocation.id.task).copied(),
                )?;
            }
            Ok(())
        })
    }
}

/// Validated inputs to the same fresh-plan decision on either transaction owner.
pub(super) struct NewSharedPlan<'a, 'plan> {
    deployment: &'a Deployment,
    tasks: &'a [PreviewSubmission<'plan>],
    deadlines: &'a BTreeMap<String, i64>,
    digest: String,
    bytes: Vec<u8>,
}

impl<'a, 'plan> NewSharedPlan<'a, 'plan> {
    pub(super) fn validate(
        deployment: &'a Deployment,
        tasks: &'a [PreviewSubmission<'plan>],
        objects: &ObjectPlan,
        deadlines: &'a BTreeMap<String, i64>,
    ) -> Result<Self, Error> {
        let (digest, bytes) = validate_request(deployment, tasks, objects, deadlines)?;
        Ok(Self {
            deployment,
            tasks,
            deadlines,
            digest,
            bytes,
        })
    }

    pub(super) fn install(self, tx: &mut impl TransactionSql) -> Result<(), Error> {
        local_preview::prepare_fresh_plan(tx, self.deployment)?;
        if placement::lock_head(tx, false)?.is_some() || local_preview::has_link(tx)? || exists(tx)?
        {
            return Err(Rejection::Conflict.into());
        }
        local_preview::insert_plan_with(tx, self.tasks, &BTreeMap::new(), |task| {
            placement::CompletionPin::SharedObject(
                self.deadlines.get(&task.invocation.id.task).copied(),
            )
        })?;
        tx.execute(
            "INSERT INTO flow_native_v1.preview_object_plan VALUES (true, $1, $2, $3)",
            &[
                &self.tasks[0].invocation.id.revision,
                &self.digest,
                &self.bytes,
            ],
        )?;
        Ok(())
    }
}

fn validate_request(
    deployment: &Deployment,
    tasks: &[PreviewSubmission<'_>],
    objects: &ObjectPlan,
    deadlines: &BTreeMap<String, i64>,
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
    validate(
        deadlines.len() <= tasks.len()
            && deadlines.iter().all(|(key, cutoff)| {
                *cutoff > 0 && tasks.iter().any(|task| task.invocation.id.task == *key)
            }),
    )?;
    let bytes = serde_json::to_vec(objects).map_err(|_| Rejection::Invalid)?;
    validate(bytes.len() <= MAX_PLAN_BYTES)?;
    Ok((digest, bytes))
}

pub(super) fn exists(tx: &mut impl TransactionSql) -> Result<bool, Error> {
    Ok(tx
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM flow_native_v1.preview_object_plan)",
            &[],
        )?
        .try_get(0)?)
}

// Both restore routes deliberately exclude shared objects. Do not treat a
// partial cut missing its object plan as a restorable unbounded scalar graph.
pub(super) fn blocks_restore(tx: &mut Transaction<'_>) -> Result<bool, Error> {
    Ok(tx.query_one(
        "SELECT EXISTS (SELECT 1 FROM flow_native_v1.preview_object_plan)
             OR EXISTS (SELECT 1 FROM flow_native_v1.invocation WHERE deadline_at_ms IS NOT NULL)
             OR EXISTS (SELECT 1 FROM flow_native_v1.acceptance WHERE cutoff_accepted_at_ms IS NOT NULL)",
        &[],
    )?.try_get(0)?)
}

pub(super) fn read(
    tx: &mut impl TransactionSql,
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
        tx: &mut impl TransactionSql,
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
            || locked.epoch > 1
            || locked.deadline_at_ms.is_some_and(|cutoff| cutoff <= 0)
            || !write_scope::matches_declaration(tx, &pins.id, None)?
        {
            return Err(Error::Invariant);
        }
        Ok(self.objects.outputs.get(&pins.id.task))
    }

    fn validate_result(
        &self,
        tx: &mut impl TransactionSql,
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

pub(super) fn check_cutoff_route(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    invocation: &LockedInvocation,
) -> Result<(), Error> {
    if invocation.deadline_at_ms.is_some() {
        let plan = read(tx, deployment)?.ok_or(Error::Invariant)?;
        plan.codec(tx, invocation)?;
    }
    Ok(())
}

pub(super) fn validate_completion(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    invocation: &LockedInvocation,
    completion: &Completion,
    bundle: Option<&ResultBundle>,
    ordinary: bool,
) -> Result<(), Error> {
    if let Some(plan) = read(tx, deployment)? {
        plan.validate_result(tx, invocation, completion, bundle, ordinary)?;
    } else if invocation.deadline_at_ms.is_some() {
        return Err(Error::Invariant);
    }
    Ok(())
}

pub(super) fn validate_replay(
    tx: &mut impl TransactionSql,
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

#[cfg(test)]
mod tests {
    use super::*;
    use flow_model::identity::blob_digest;

    #[test]
    fn shared_deadline_pins_allow_mixed_and_past_cutoffs_but_not_retry() {
        let deployment = Deployment {
            namespace: NAMESPACE.into(),
            incarnation: "fixture".into(),
        };
        let objects = ObjectPlan {
            outputs: BTreeMap::from([(
                "producer".into(),
                ObjectCodec {
                    id: flow_model::ordinary_object::CodecId::Json,
                    version: 1,
                    max_bytes: 64,
                    module: None,
                },
            )]),
        };
        let revision = blob_digest(b"deadline graph");
        let invocations = ["producer", "scalar"].map(|name| Invocation {
            id: InvocationId {
                run: RUN.into(),
                revision: revision.clone(),
                task: name.into(),
            },
            definition: revision.clone(),
            inputs: blob_digest(name.as_bytes()),
            output_contract: objects.digest(),
            loss_policy: LossPolicy::Hold,
        });
        let mut tasks = invocations.each_ref().map(|invocation| PreviewSubmission {
            invocation,
            predecessors: &[],
            retry: None,
        });
        let exact = BTreeMap::from([("producer".into(), i64::MAX), ("scalar".into(), 1)]);
        assert!(validate_request(&deployment, &tasks, &objects, &exact).is_ok());
        for invalid in [
            BTreeMap::from([("unknown".into(), 1)]),
            BTreeMap::from([("scalar".into(), 0)]),
        ] {
            assert!(matches!(
                validate_request(&deployment, &tasks, &objects, &invalid),
                Err(Error::Rejected(Rejection::Invalid))
            ));
        }
        tasks[0].retry = Some(RetryPolicy::fixed(1));
        assert!(matches!(
            validate_request(&deployment, &tasks, &objects, &exact),
            Err(Error::Rejected(Rejection::Invalid))
        ));
    }
}
