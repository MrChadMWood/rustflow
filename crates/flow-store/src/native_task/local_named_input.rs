//! The one supported named input of a private SQLite ordinary graph.
use super::executable_origin::{
    CheckedNamedOrigin, ExecutableWorkerPin, NamedOriginSubmission, require_deployment,
};
use super::*;
use crate::native_artifacts::LocalArtifacts;
use flow_model::{
    artifact_ref::ArtifactRef,
    ordinary_object::{ObjectCodec, ObjectFailure},
    result_bundle::{NamedReturnContract, ResultBundle},
    workflow::partitions::ports::TaskPort,
};

// This value comes from the admission snapshot and is retained on the
// consumer's existing acceptance row, separate from its ordinary result.
#[derive(PartialEq, Eq)]
pub(super) struct ResolvedInput {
    receipt: Receipt,
    codec: ObjectCodec,
    reference: ArtifactRef,
}

/// Claimed input and independently checked construction identity. The child
/// still checks its actual executable; this handle grants no completion route.
#[doc(hidden)]
pub struct LocalNamedOriginConsumer<'a> {
    admission: Admission,
    origin: CheckedNamedOrigin<'a>,
    resolved: ResolvedInput,
}

impl LocalNamedOriginConsumer<'_> {
    pub fn admission(&self) -> &Admission {
        &self.admission
    }

    pub fn argument(&self) -> (&str, &str, &Receipt, &ObjectCodec, &ArtifactRef) {
        let input = self.origin.input();
        (
            input.parameter(),
            input.slot(),
            &self.resolved.receipt,
            &self.resolved.codec,
            &self.resolved.reference,
        )
    }
}

#[doc(hidden)]
#[derive(Clone, PartialEq, Eq)]
pub struct LocalNamedInput {
    parameter: String,
    producer: InvocationId,
    port: TaskPort,
}
impl LocalNamedInput {
    pub fn new(
        parameter: &str,
        producer: &InvocationId,
        contract: &NamedReturnContract,
        name: &str,
    ) -> Result<Self> {
        require(
            valid_key(parameter)
                && super::named_returns::local_shape(contract)
                && contract.slots().contains_key(name)
                && producer.run == local_preview::RUN
                && producer.task == contract.task().task_path()
                && contract.task().definition_id().strip_prefix("definition:")
                    == Some(producer.revision.as_str()),
        )?;
        let port = TaskPort::named_output(
            contract.task(),
            name,
            flow_model::Limits {
                bytes: 64,
                depth: 4,
                nodes: 16,
                integer_digits: 20,
            },
        )
        .map_err(|_| Rejection::Invalid)?;
        Ok(Self {
            parameter: parameter.into(),
            producer: producer.clone(),
            port,
        })
    }
    pub fn digest(&self) -> String {
        let mut bytes = b"rustflow/local-preview/named-input/v1\0".to_vec();
        serde_json::to_writer(&mut bytes, &(&self.parameter, &self.producer, &self.port))
            .expect("bounded binding");
        flow_model::identity::blob_digest(&bytes)
    }
    pub fn parameter(&self) -> &str {
        &self.parameter
    }
    pub fn producer(&self) -> &InvocationId {
        &self.producer
    }
    pub fn slot(&self) -> &str {
        self.port.name()
    }

    fn matches(&self, invocation: &Invocation) -> bool {
        invocation.is_valid()
            && invocation.id.run == self.producer.run
            && invocation.id.revision == self.producer.revision
            && invocation.id.task != self.producer.task
            && invocation.definition == invocation.id.revision
            && invocation.inputs == self.digest()
            && invocation.output_contract == local_preview::output_contract()
            && invocation.loss_policy == LossPolicy::Hold
    }

    pub(super) fn verify_pins(&self, tx: &Connection, invocation: &Invocation) -> Result<()> {
        if !self.matches(invocation) {
            return Err(Rejection::Conflict.into());
        }
        super::preview_retry::verify_pins(
            tx,
            invocation,
            std::slice::from_ref(&self.producer.task),
            None,
            None,
        )
    }

    pub(super) fn resolve(
        &self,
        tx: &Connection,
        evidence: &[PredecessorEvidence],
    ) -> Result<ResolvedInput> {
        let [edge] = evidence else {
            return Err(CommandError::Format);
        };
        let contract =
            super::named_returns::read_contract(tx, &self.producer)?.ok_or(CommandError::Format)?;
        let (receipt, bundle) =
            super::named_returns::read_accepted(tx, &edge.commit, local_preview::NAMESPACE)?
                .ok_or(CommandError::Format)?;
        if edge.task != self.producer.task
            || receipt.completion.fence.invocation != self.producer
            || receipt.completion.fence.epoch != 1
            || receipt.completion.commit != edge.commit
            || receipt.completion.commit != format!("local:{}", receipt.completion.fence.attempt)
            || receipt.completion.outcome != edge.outcome
        {
            return Err(CommandError::Format);
        }
        let (codec, reference) = contract
            .resolve_port(&bundle, &self.port)
            .map_err(|_| CommandError::Format)?;
        Ok(ResolvedInput {
            receipt,
            codec: codec.clone(),
            reference: reference.clone(),
        })
    }
    fn canonical_link(&self, consumer: &Completion, resolved: &ResolvedInput) -> Result<Vec<u8>> {
        self.link("local-named-input-v1", consumer, resolved)
    }

    fn admission_link(&self, consumer: &Fence, resolved: &ResolvedInput) -> Result<Vec<u8>> {
        self.link("local-named-input-admission-v1", consumer, resolved)
    }

    fn link(
        &self,
        format: &str,
        consumer: &impl serde::Serialize,
        resolved: &ResolvedInput,
    ) -> Result<Vec<u8>> {
        let wire = serde_json::json!({
            "format": format,
            "consumer": consumer,
            "input": self.digest(),
            "parameter": self.parameter,
            "port": self.port,
            "producer": resolved.receipt,
            "reference": resolved.reference.to_value(),
        });
        let bytes = flow_model::identity::canonical(
            &wire,
            flow_model::Limits {
                bytes: 8192,
                depth: 16,
                nodes: 256,
                integer_digits: 20,
            },
        )
        .map_err(|_| CommandError::Format)?;
        Ok(bytes)
    }

    fn verify_accepted(&self, tx: &Connection, consumer: &InvocationId) -> Result<()> {
        let commit: Option<String> = tx
            .query_row(
                "SELECT commit_id FROM accepted WHERE (run,revision,task) = (?1,?2,?3)",
                params![consumer.run, consumer.revision, consumer.task],
                |r| r.get(0),
            )
            .optional()?;
        let Some(commit) = commit else { return Ok(()) };
        let receipt = lookup(tx, local_preview::NAMESPACE, &commit)?.ok_or(CommandError::Format)?;
        let evidence = super::predecessors::successful(
            tx,
            consumer,
            &serde_json::to_string(&[&self.producer.task]).map_err(|_| CommandError::Format)?,
        )?
        .ok_or(CommandError::Format)?;
        let resolved = self.resolve(tx, &evidence)?;
        verify_link(
            tx,
            &commit,
            &self.canonical_link(&receipt.completion, &resolved)?,
        )
    }
}

pub(super) fn retain_origin_admission_link(
    tx: &Connection,
    origin: &CheckedNamedOrigin<'_>,
    expected: &Receipt,
    fence: &Fence,
    predecessors: &[PredecessorEvidence],
) -> Result<ResolvedInput> {
    let resolved = origin.input().resolve(tx, predecessors)?;
    if &resolved.receipt != expected
        || resolved.receipt.completion.fence.deployment != fence.deployment
    {
        return Err(Rejection::Conflict.into());
    }
    let canonical = origin.input().admission_link(fence, &resolved)?;
    if tx.execute(
        "UPDATE attempt SET named_input = ?2 WHERE id = ?1 AND named_input IS NULL",
        params![fence.attempt, canonical],
    )? != 1
    {
        return Err(CommandError::Format);
    }
    Ok(resolved)
}

#[doc(hidden)]
pub struct LocalNamedConsumer {
    admission: Admission,
    input: LocalNamedInput,
    resolved: ResolvedInput,
}
impl LocalNamedConsumer {
    pub fn admission(&self) -> &Admission {
        &self.admission
    }
    pub fn argument(&self) -> (&ObjectCodec, &ArtifactRef) {
        (&self.resolved.codec, &self.resolved.reference)
    }
    pub(super) fn check(
        &self,
        tx: &Connection,
        completion: &Completion,
        bundle: Option<&ResultBundle>,
    ) -> Result<Vec<u8>> {
        if self.admission.fence != completion.fence
            || !match (completion.status, bundle) {
                (OutcomeStatus::Succeeded, Some(bundle)) => {
                    bundle.is_inline_ordinary()
                        && bundle.workspace() == local_preview::NAMESPACE
                        && bundle.outcome_digest() == completion.outcome
                }
                (OutcomeStatus::Failed, None) => {
                    super::ordinary_object::matches_failure(&completion.outcome)
                }
                _ => false,
            }
        {
            return Err(Rejection::Conflict.into());
        }
        self.input.verify_pins(tx, &self.admission.invocation)?;
        if self.input.resolve(tx, &self.admission.predecessors)? != self.resolved {
            return Err(Rejection::Conflict.into());
        }
        self.input.canonical_link(completion, &self.resolved)
    }
}

pub(super) fn verify_link(tx: &Connection, commit: &str, expected: &[u8]) -> Result<()> {
    let retained: Option<Vec<u8>> = tx.query_row("SELECT CASE WHEN length(named_input) BETWEEN 1 AND 8192 THEN named_input END FROM accepted WHERE commit_id = ?1", [commit], |r| r.get(0))?;
    if retained.as_deref() != Some(expected) {
        return Err(CommandError::Format);
    }
    Ok(())
}

impl SqliteTaskStore {
    /// Claim one exact consumer against a known producer receipt. Absence of
    /// eligible predecessor evidence never grants a replacement attempt.
    #[doc(hidden)]
    pub fn claim_local_named_origin_consumer<'a>(
        &mut self,
        expected: &Deployment,
        submission: NamedOriginSubmission<'a>,
        producer: &Receipt,
        worker: &str,
        lease_ms: u32,
    ) -> Result<Option<LocalNamedOriginConsumer<'a>>> {
        require_deployment(&self.deployment, expected)?;
        let origin = CheckedNamedOrigin::new(submission)?;
        let complete = &producer.completion;
        require(
            complete.status == OutcomeStatus::Succeeded
                && valid_fence(&complete.fence)
                && complete.fence.deployment == *expected
                && complete.fence.invocation == origin.producer().id
                && complete.fence.epoch == 1
                && complete.commit == format!("local:{}", complete.fence.attempt)
                && valid_digest(&complete.outcome),
        )?;
        let mut resolved = None;
        let admission = self.claim_inner(
            &origin.consumer().id,
            worker,
            lease_ms,
            None,
            None,
            protected::ClaimRoute::NamedOriginConsumer {
                origin: &origin,
                producer,
                resolved: &mut resolved,
            },
        )?;
        match (admission, resolved) {
            (Some(admission), Some(resolved)) => Ok(Some(LocalNamedOriginConsumer {
                admission,
                origin,
                resolved,
            })),
            (None, None) => Ok(None),
            _ => Err(CommandError::Format),
        }
    }

    /// Verify exact admission provenance, read only the selected verified
    /// bytes without a SQL transaction, then recheck the live admission.
    #[doc(hidden)]
    pub fn read_local_named_origin_argument(
        &self,
        attempt: &LocalNamedOriginConsumer<'_>,
        cas: &LocalArtifacts,
        deadline: std::time::Instant,
    ) -> Result<Vec<u8>> {
        self.verify_local_named_origin_consumer(attempt)?;
        let bytes = cas
            .read_verified(
                &attempt.resolved.reference,
                attempt.resolved.codec.max_bytes,
                deadline,
            )
            .map_err(CommandError::Artifact)?;
        self.verify_local_named_origin_consumer(attempt)?;
        Ok(bytes)
    }

    /// Check the original graph, consumer fence and input provenance in one
    /// snapshot before returning the independent executable expectation.
    #[doc(hidden)]
    pub fn verify_local_named_origin_consumer<'a>(
        &self,
        attempt: &'a LocalNamedOriginConsumer<'_>,
    ) -> Result<(&'a str, &'a ExecutableWorkerPin)> {
        let tx = self.conn.unchecked_transaction()?;
        require_active(&tx, &self.deployment)?;
        let fence = &attempt.admission.fence;
        active_deadline(&tx, &self.deployment, fence, now(&tx)?)?;
        placement::registered_slot(&tx, &self.deployment, &fence.worker_incarnation)?;
        let input = attempt.origin.input();
        if !attempt.origin.matches_consumer(&tx, true)?
            || input.resolve(&tx, &attempt.admission.predecessors)? != attempt.resolved
        {
            return Err(Rejection::Conflict.into());
        }
        let expected = input.admission_link(fence, &attempt.resolved)?;
        let retained: Option<Vec<u8>> = tx.query_row(
            "SELECT CASE WHEN length(named_input) BETWEEN 1 AND 8192 THEN named_input END FROM attempt WHERE id = ?1",
            [&fence.attempt], |row| row.get(0),
        )?;
        if retained.as_deref() != Some(expected.as_slice()) {
            return Err(Rejection::Conflict.into());
        }
        tx.commit()?;
        Ok(attempt.origin.consumer_selection())
    }

    #[doc(hidden)]
    pub fn submit_local_named_dependency(
        &mut self,
        producer: &Invocation,
        contract: &NamedReturnContract,
        consumer: &Invocation,
        input: &LocalNamedInput,
    ) -> Result<()> {
        self.submit_local_named_dependency_bound(producer, contract, consumer, input, None)
    }

    /// Retain a checked named-origin graph in the existing named submission
    /// transaction. Submission itself is not claim authority.
    #[doc(hidden)]
    pub fn submit_local_named_origin(
        &mut self,
        expected: &Deployment,
        submission: super::executable_origin::NamedOriginSubmission<'_>,
    ) -> Result<()> {
        let (_, _, producer, contract, consumer, input, _) = submission;
        let canonical = super::executable_origin::named_pin(submission)?;
        self.submit_local_named_dependency_bound(
            producer,
            contract,
            consumer,
            input,
            Some((expected, canonical)),
        )
    }

    /// Recheck the exact pending graph and origin in one read snapshot.
    #[doc(hidden)]
    pub fn verify_local_named_origin(
        &self,
        expected: &Deployment,
        submission: super::executable_origin::NamedOriginSubmission<'_>,
    ) -> Result<bool> {
        let (_, _, producer, contract, consumer, input, _) = submission;
        super::executable_origin::require_deployment(&self.deployment, expected)?;
        let canonical = super::executable_origin::named_pin(submission)?;
        let tx = self.conn.unchecked_transaction()?;
        require_active(&tx, expected)?;
        let matched = super::executable_origin::matches_named(
            &tx, producer, contract, consumer, input, &canonical,
        )?;
        tx.commit()?;
        Ok(matched)
    }

    fn submit_local_named_dependency_bound(
        &mut self,
        producer: &Invocation,
        contract: &NamedReturnContract,
        consumer: &Invocation,
        input: &LocalNamedInput,
        origin: Option<(&Deployment, Vec<u8>)>,
    ) -> Result<()> {
        require(
            self.deployment.namespace == local_preview::NAMESPACE
                && producer.id == input.producer
                && input.matches(consumer)
                && super::named_returns::local_shape(contract)
                && contract.task() == input.port.owner()
                && contract.slots().contains_key(input.slot()),
        )?;
        let submit_producer = Self::prepare_bound_submission(
            producer,
            None,
            &[],
            None,
            None,
            Some(placement::CompletionPin::NamedPreview(contract)),
        )?;
        let dependent = Self::prepare_bound_submission(
            consumer,
            None,
            std::slice::from_ref(&input.producer.task),
            None,
            None,
            Some(placement::CompletionPin::NamedConsumer),
        )?;
        self.write(|tx, deployment| {
            if let Some((expected, canonical)) = &origin {
                super::executable_origin::require_deployment(deployment, expected)?;
                if super::executable_origin::matches_named(
                    tx, producer, contract, consumer, input, canonical,
                )? {
                    return Ok(());
                }
            }
            local_preview::require_fresh(tx)?;
            submit_producer(tx, deployment)?;
            dependent(tx, deployment)?;
            input.verify_pins(tx, consumer)?;
            if let Some((_, canonical)) = &origin {
                super::executable_origin::retain(tx, &producer.id, canonical)?;
                super::executable_origin::retain(tx, &consumer.id, canonical)?;
                if !super::executable_origin::matches_named(
                    tx, producer, contract, consumer, input, canonical,
                )? {
                    return Err(CommandError::Format);
                }
            }
            Ok(())
        })
    }

    #[doc(hidden)]
    pub fn verify_local_named_dependency(
        &self,
        producer: &Invocation,
        contract: &NamedReturnContract,
        consumer: &Invocation,
        input: &LocalNamedInput,
    ) -> Result<Vec<local_preview::TaskSnapshot>> {
        let tx = self.conn.unchecked_transaction()?;
        require_active(&tx, &self.deployment)?;
        let (_, snapshot) = Self::read_local_preview(&tx)?;
        if snapshot.len() != 2
            || producer.id != input.producer
            || super::executable_origin::guarded(&tx, &producer.id)?
            || super::executable_origin::guarded(&tx, &consumer.id)?
            || super::named_returns::read_contract(&tx, &producer.id)?.as_ref() != Some(contract)
            || contract.task() != input.port.owner()
            || !contract.slots().contains_key(input.slot())
        {
            return Err(Rejection::Conflict.into());
        }
        super::preview_retry::verify_pins(&tx, producer, &[], None, None)?;
        input.verify_pins(&tx, consumer)?;
        input.verify_accepted(&tx, &consumer.id)?;
        tx.commit()?;
        Ok(snapshot)
    }

    #[doc(hidden)]
    pub fn claim_local_named_consumer(
        &mut self,
        invocation: &Invocation,
        input: &LocalNamedInput,
        worker: &str,
        lease_ms: u32,
    ) -> Result<Option<LocalNamedConsumer>> {
        let mut resolved = None;
        let admission = self.claim_inner(
            &invocation.id,
            worker,
            lease_ms,
            None,
            None,
            protected::ClaimRoute::NamedConsumer {
                invocation,
                input,
                resolved: &mut resolved,
            },
        )?;
        match (admission, resolved) {
            (Some(admission), Some(resolved)) => Ok(Some(LocalNamedConsumer {
                admission,
                input: input.clone(),
                resolved,
            })),
            (None, None) => Ok(None),
            _ => Err(CommandError::Format),
        }
    }

    #[doc(hidden)]
    pub fn complete_local_named_consumer(
        &mut self,
        attempt: &LocalNamedConsumer,
        bundle: Option<&ResultBundle>,
        failure: Option<ObjectFailure>,
    ) -> Result<Receipt> {
        let fence = attempt.admission.fence.clone();
        let completion = Completion {
            commit: format!("local:{}", fence.attempt),
            fence,
            status: if bundle.is_some() {
                OutcomeStatus::Succeeded
            } else {
                OutcomeStatus::Failed
            },
            outcome: bundle.map_or_else(
                || failure.map_or_else(local_preview::failed_outcome, ObjectFailure::digest),
                ResultBundle::outcome_digest,
            ),
        };
        self.complete_with(
            &completion,
            bundle,
            None,
            None,
            false,
            None,
            Some(super::local_named_attempt::Authority::Consumer(attempt)),
        )
    }
}
