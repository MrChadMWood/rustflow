//! Trusted handoff for retry-safe ordinary execution with retained state.

use flow_model::{
    Error,
    artifact_ref::ArtifactRef,
    native_task::{
        Admission, Deployment, Fence, Invocation, InvocationId, LossPolicy, MAX_LEASE_MS,
        OutcomeStatus, PredecessorEvidence, Receipt, canonical_predecessors, valid_digest,
        valid_key,
    },
    result_bundle::{ProposedOutcome, ReturnValue},
};
use flow_store::{
    artifact_verification::{S3VersionReader, read_configured_s3_version},
    worker_checkpoint::{WorkerCheckpointPin, WorkerCheckpointReads},
};
use std::time::Instant;

pub use flow_store::worker_checkpoint::MAX_CHECKPOINT_BYTES;
/// Includes one EOF probe per artifact, even for an empty artifact.
pub const MAX_ARTIFACT_READ_BYTES: u64 = 1024 * 1024;

const WRONG_ADMISSION: Error = Error("REPLACEMENT_ADMISSION_MISMATCH");
const WRONG_PREDECESSOR: Error = Error("REPLACEMENT_PREDECESSOR_MISMATCH");
const WRONG_CHECKPOINT: Error = Error("REPLACEMENT_CHECKPOINT_MISMATCH");

type ReadArtifact<'a> = dyn Fn(&ArtifactRef, u64, Instant) -> Result<Vec<u8>, Error> + 'a;

/// Provisioned by the trusted deployment, not selected from task data. Only
/// managed local CAS and the configured exact-version transport are supported.
pub struct ReplacementArtifacts<'a>(Box<ReadArtifact<'a>>);

impl<'a> ReplacementArtifacts<'a> {
    #[cfg(target_os = "linux")]
    pub fn local(artifacts: &'a flow_store::native_artifacts::LocalArtifacts) -> Self {
        Self(Box::new(move |reference, limit, deadline| {
            artifacts.read_verified(reference, limit, deadline)
        }))
    }

    pub fn s3(reader: &'a impl S3VersionReader) -> Self {
        Self(Box::new(move |reference, limit, deadline| {
            read_configured_s3_version(reader, reference, limit, deadline)
        }))
    }
}

/// One deployment-owned registration of the exact ordinary invocation and
/// predecessor set. The embedder must bind its dispatch implementation to
/// these pins and must not route this work through a cold-start fallback.
pub struct ReplacementWorker<'a> {
    deployment: Deployment,
    invocation: Invocation,
    predecessors: Vec<String>,
    artifacts: ReplacementArtifacts<'a>,
}

#[derive(Debug)]
pub enum HandoffError<C> {
    Store(C),
    Inputs(Error),
}

/// Values from the exact successful predecessor receipts in task-key order.
pub struct PredecessorInput {
    pub receipt: Receipt,
    pub value: VerifiedReturn,
}

pub enum VerifiedReturn {
    Null,
    Bool(bool),
    Integer(i64),
    Artifact {
        reference: ArtifactRef,
        bytes: Vec<u8>,
    },
}

pub struct VerifiedCheckpoint {
    pub pin: WorkerCheckpointPin,
    pub bytes: Vec<u8>,
}

pub struct ReplacementInputs {
    pub admission: Admission,
    pub predecessors: Vec<PredecessorInput>,
    /// Absent only on the first attempt. Replacement gets the exact verified
    /// bytes, not a ref to reopen or an instruction to rerun from scratch.
    pub checkpoint: Option<VerifiedCheckpoint>,
}

impl<'a> ReplacementWorker<'a> {
    pub fn new(
        deployment: &Deployment,
        invocation: &Invocation,
        predecessors: &[String],
        artifacts: ReplacementArtifacts<'a>,
    ) -> Result<Self, Error> {
        if !valid_key(&deployment.namespace)
            || !valid_key(&deployment.incarnation)
            || !invocation.is_valid()
            || invocation.loss_policy != LossPolicy::RetrySafe
        {
            return Err(Error("INVALID_REPLACEMENT_REGISTRATION"));
        }
        let predecessors = canonical_predecessors(&invocation.id, predecessors)
            .ok_or(Error("INVALID_REPLACEMENT_REGISTRATION"))?;
        Ok(Self {
            deployment: deployment.clone(),
            invocation: invocation.clone(),
            predecessors,
            artifacts,
        })
    }

    /// Claim once and call the trusted dispatch only after a successful exact
    /// input preflight and a second live fence check, without an open control
    /// transaction. The worker incarnation must come from a committed worker
    /// registration. `None` means no handoff, not proof no claim committed.
    /// An error also means no handoff; leave any claim to fenced recovery.
    /// This does not renew the lease, stop a running body, or accept a result.
    pub fn dispatch<S: WorkerCheckpointReads, T>(
        &self,
        store: &mut S,
        selector: &InvocationId,
        worker_incarnation: &str,
        lease_ms: u32,
        deadline: Instant,
        dispatch: impl FnOnce(ReplacementInputs) -> T,
    ) -> Result<Option<T>, HandoffError<S::Error>> {
        if selector != &self.invocation.id {
            return Ok(None);
        }
        if store.deployment() != &self.deployment
            || !valid_key(worker_incarnation)
            || !(1..=MAX_LEASE_MS).contains(&lease_ms)
        {
            return Err(HandoffError::Inputs(WRONG_ADMISSION));
        }
        live(deadline).map_err(HandoffError::Inputs)?;
        let Some(admission) = store
            .claim(selector, worker_incarnation, lease_ms)
            .map_err(HandoffError::Store)?
        else {
            return Ok(None);
        };
        let fence = &admission.fence;
        if admission.invocation != self.invocation
            || fence.invocation != self.invocation.id
            || fence.deployment != self.deployment
            || fence.worker_incarnation != worker_incarnation
            || !valid_fence(fence)
            || !self.predecessors.iter().map(String::as_str).eq(admission
                .predecessors
                .iter()
                .map(|entry| entry.task.as_str()))
        {
            return Err(HandoffError::Inputs(WRONG_ADMISSION));
        }

        live(deadline).map_err(HandoffError::Inputs)?;
        let pin = store
            .checkpoint_for_fence(fence)
            .map_err(HandoffError::Store)?;
        match &pin {
            None if fence.epoch == 1 => (),
            None => {
                return Err(HandoffError::Inputs(Error(
                    "REPLACEMENT_CHECKPOINT_MISSING",
                )));
            }
            Some(pin) if valid_checkpoint(fence, pin) => (),
            Some(_) => return Err(HandoffError::Inputs(WRONG_CHECKPOINT)),
        }

        // Resolve the entire metadata cut and admit its declared read cost
        // before opening an artifact. Never substitute a different commit.
        let mut budget = MAX_ARTIFACT_READ_BYTES;
        if let Some(pin) = &pin {
            if pin.artifact.byte_count() > MAX_CHECKPOINT_BYTES {
                return Err(HandoffError::Inputs(Error("RESOURCE_LIMIT")));
            }
            charge(&mut budget, &pin.artifact).map_err(HandoffError::Inputs)?;
        }
        let mut retained = Vec::with_capacity(self.predecessors.len());
        for expected in &admission.predecessors {
            let (receipt, value) = retained_return(store, fence, expected, deadline)?;
            if let ReturnValue::Artifact(reference) = &value {
                charge(&mut budget, reference).map_err(HandoffError::Inputs)?;
            }
            retained.push((receipt, value));
        }

        let read = |reference: &ArtifactRef| {
            live(deadline)?;
            (self.artifacts.0)(reference, reference.byte_count(), deadline)
        };
        let mut predecessors = Vec::with_capacity(retained.len());
        for (receipt, value) in retained {
            let value = match value {
                ReturnValue::Null => VerifiedReturn::Null,
                ReturnValue::Bool(value) => VerifiedReturn::Bool(value),
                ReturnValue::Integer(value) => VerifiedReturn::Integer(value),
                ReturnValue::Artifact(reference) => {
                    let bytes = read(&reference).map_err(HandoffError::Inputs)?;
                    VerifiedReturn::Artifact { reference, bytes }
                }
            };
            predecessors.push(PredecessorInput { receipt, value });
        }
        let checkpoint = match &pin {
            Some(pin) => Some(VerifiedCheckpoint {
                bytes: read(&pin.artifact).map_err(HandoffError::Inputs)?,
                pin: pin.clone(),
            }),
            None => None,
        };

        live(deadline).map_err(HandoffError::Inputs)?;
        if store
            .checkpoint_for_fence(fence)
            .map_err(HandoffError::Store)?
            != pin
            || store.deployment() != &self.deployment
        {
            return Err(HandoffError::Inputs(WRONG_CHECKPOINT));
        }
        live(deadline).map_err(HandoffError::Inputs)?;
        Ok(Some(dispatch(ReplacementInputs {
            admission,
            predecessors,
            checkpoint,
        })))
    }
}

fn retained_return<S: WorkerCheckpointReads>(
    store: &S,
    fence: &Fence,
    expected: &PredecessorEvidence,
    deadline: Instant,
) -> Result<(Receipt, ReturnValue), HandoffError<S::Error>> {
    live(deadline).map_err(HandoffError::Inputs)?;
    if !valid_key(&expected.commit) || !valid_digest(&expected.outcome) {
        return Err(HandoffError::Inputs(WRONG_PREDECESSOR));
    }
    let receipt = store
        .lookup(&expected.commit)
        .map_err(HandoffError::Store)?
        .ok_or(HandoffError::Inputs(Error("REPLACEMENT_RECEIPT_MISSING")))?;
    let completed = &receipt.completion;
    let writer = &completed.fence;
    if completed.commit != expected.commit
        || completed.outcome != expected.outcome
        || completed.status != OutcomeStatus::Succeeded
        || !valid_fence(writer)
        || writer.deployment.namespace != fence.deployment.namespace
        || writer.invocation.run != fence.invocation.run
        || writer.invocation.revision != fence.invocation.revision
        || writer.invocation.task != expected.task
    {
        return Err(HandoffError::Inputs(WRONG_PREDECESSOR));
    }
    live(deadline).map_err(HandoffError::Inputs)?;
    let bundle = store
        .lookup_bundle(&expected.commit)
        .map_err(HandoffError::Store)?
        .ok_or(HandoffError::Inputs(Error("REPLACEMENT_BUNDLE_MISSING")))?;
    match bundle.proposal() {
        ProposedOutcome::Succeeded {
            returned: Some(value),
            outputs,
            checks,
        } if outputs.is_empty()
            && checks.is_empty()
            && bundle.workspace() == fence.deployment.namespace
            && bundle.outcome_digest() == completed.outcome =>
        {
            Ok((receipt, value.clone()))
        }
        _ => Err(HandoffError::Inputs(WRONG_PREDECESSOR)),
    }
}

fn live(deadline: Instant) -> Result<(), Error> {
    if Instant::now() >= deadline {
        return Err(Error("ARTIFACT_DEADLINE"));
    }
    Ok(())
}

fn charge(budget: &mut u64, reference: &ArtifactRef) -> Result<(), Error> {
    *budget = budget
        .checked_sub(reference.byte_count())
        .and_then(|left| left.checked_sub(1))
        .ok_or(Error("RESOURCE_LIMIT"))?;
    Ok(())
}

fn valid_fence(fence: &Fence) -> bool {
    fence.epoch > 0
        && fence.invocation.is_valid()
        && [
            &fence.deployment.namespace,
            &fence.deployment.incarnation,
            &fence.attempt,
            &fence.worker_incarnation,
        ]
        .into_iter()
        .all(|value| valid_key(value))
}

fn valid_checkpoint(fence: &Fence, pin: &WorkerCheckpointPin) -> bool {
    // Retained provenance may come from a previous deployment incarnation
    // after restore. It cannot authorize anything in the live incarnation.
    valid_fence(&pin.writer)
        && pin.writer.epoch < fence.epoch
        && pin.writer.invocation == fence.invocation
        && pin.writer.deployment.namespace == fence.deployment.namespace
        && (pin.writer.deployment != fence.deployment || pin.writer.attempt != fence.attempt)
        && pin.artifact.workspace_id() == fence.deployment.namespace
}
