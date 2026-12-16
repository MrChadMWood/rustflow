//! The one supported named input of a private SQLite ordinary graph.
use super::executable_origin::{
    CheckedNamedOrigin, ExecutableWorkerPin, NamedConsumerOrigin, NamedOriginSubmission,
    SdkNamedOrigin, require_deployment,
};
use super::*;
use crate::native_artifacts::LocalArtifacts;
use flow_model::{
    artifact_ref::ArtifactRef,
    ordinary_object::{AttemptFailure, ObjectCodec},
    result_bundle::{NamedReturnContract, ResultBundle},
    workflow::partitions::ports::TaskPort,
};
use std::collections::BTreeMap;

// This value comes from the admission snapshot. Its canonical links are
// retained separately from the consumer's ordinary result.
#[derive(PartialEq, Eq)]
pub(super) struct ResolvedInput {
    pub(super) receipt: Receipt,
    pub(super) codec: ObjectCodec,
    pub(super) reference: ArtifactRef,
}

/// Claimed input and independently checked construction identity. The child
/// checks its actual executable. Only the trusted private runner may report
/// the result of its one exchange; this handle is not a dispatch token.
#[doc(hidden)]
pub struct LocalNamedOriginConsumer<'a> {
    admission: Admission,
    origin: CheckedNamedOrigin<'a>,
    resolved: ResolvedInput,
    exchange: ConsumerExchange,
}

enum ConsumerExchange {
    Pending,
    Started,
    Finished(Option<ResultBundle>),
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

    fn verify_input(&self, tx: &Connection) -> Result<()> {
        verify_origin_input(tx, self.origin.input(), &self.admission, &self.resolved)
    }
}

pub(super) fn verify_origin_input(
    tx: &Connection,
    input: &LocalNamedInput,
    admission: &Admission,
    resolved: &ResolvedInput,
) -> Result<()> {
    if &input.resolve(tx, &admission.predecessors)? != resolved {
        return Err(Rejection::Conflict.into());
    }
    input.verify_admission_link(tx, &admission.fence, resolved)
}

impl LocalNamedOriginConsumer<'_> {
    pub(super) fn check_completion(
        &self,
        tx: &Connection,
        completion: &Completion,
        bundle: Option<&ResultBundle>,
        replay: bool,
    ) -> Result<Vec<u8>> {
        let ConsumerExchange::Finished(Some(prepared)) = &self.exchange else {
            return Err(Rejection::Conflict.into());
        };
        let fence = &self.admission.fence;
        if fence != &completion.fence
            || completion.status != OutcomeStatus::Succeeded
            || completion.outcome != prepared.outcome_digest()
            || bundle != Some(prepared)
        {
            return Err(Rejection::Conflict.into());
        }
        let matches = if replay {
            self.origin.matches_accepted_consumer(tx)?
        } else {
            placement::registered_slot(tx, &fence.deployment, &fence.worker_incarnation)?;
            self.origin.matches_consumer(tx, true)?
        };
        if !matches {
            return Err(Rejection::Conflict.into());
        }
        self.verify_input(tx)?;
        self.origin
            .input()
            .canonical_link(completion, &self.resolved)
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
        require(super::named_returns::local_shape(contract))?;
        Self::from_slot(parameter, producer, contract, name)
    }

    pub fn new_stock(
        parameter: &str,
        producer: &InvocationId,
        contract: &NamedReturnContract,
        name: &str,
    ) -> Result<Self> {
        require(SqliteTaskStore::supports_stock_named_slots(
            contract.slots(),
        ))?;
        Self::from_slot(parameter, producer, contract, name)
    }

    pub(in crate::native_task) fn new_sdk(
        parameter: &str,
        producer: &InvocationId,
        contract: &NamedReturnContract,
        name: &str,
    ) -> Result<Self> {
        require(sdk_shape(contract, name))?;
        Self::from_slot(parameter, producer, contract, name)
    }

    fn from_slot(
        parameter: &str,
        producer: &InvocationId,
        contract: &NamedReturnContract,
        name: &str,
    ) -> Result<Self> {
        require(
            valid_key(parameter)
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

    #[doc(hidden)]
    pub fn matches_edge(&self, invocation: &Invocation) -> bool {
        invocation.is_valid()
            && invocation.id.run == self.producer.run
            && invocation.id.revision == self.producer.revision
            && invocation.id.task != self.producer.task
            && invocation.definition == invocation.id.revision
            && invocation.inputs == self.digest()
            && invocation.loss_policy == LossPolicy::Hold
    }

    pub(super) fn verify_pins(
        &self,
        tx: &Connection,
        invocation: &Invocation,
        placement: Option<&[u8]>,
    ) -> Result<()> {
        if invocation.output_contract != local_preview::output_contract() {
            return Err(Rejection::Conflict.into());
        }
        self.verify_edge_pins(tx, invocation, placement)
    }

    // The origin-bound routes validate the completion contract separately.
    pub(super) fn verify_edge_pins(
        &self,
        tx: &Connection,
        invocation: &Invocation,
        placement: Option<&[u8]>,
    ) -> Result<()> {
        if !self.matches_edge(invocation) {
            return Err(Rejection::Conflict.into());
        }
        super::preview_retry::verify_pins(
            tx,
            invocation,
            std::slice::from_ref(&self.producer.task),
            None,
            placement,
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
    pub(super) fn canonical_link(
        &self,
        consumer: &Completion,
        resolved: &ResolvedInput,
    ) -> Result<Vec<u8>> {
        self.link("local-named-input-v1", consumer, resolved)
    }

    fn admission_link(&self, consumer: &Fence, resolved: &ResolvedInput) -> Result<Vec<u8>> {
        self.link("local-named-input-admission-v1", consumer, resolved)
    }

    pub(super) fn verify_admission_link(
        &self,
        tx: &Connection,
        fence: &Fence,
        resolved: &ResolvedInput,
    ) -> Result<()> {
        let expected = self.admission_link(fence, resolved)?;
        let retained: Option<Vec<u8>> = tx.query_row(
            "SELECT CASE WHEN length(named_input) BETWEEN 1 AND 8192 THEN named_input END FROM attempt WHERE id = ?1",
            [&fence.attempt], |row| row.get(0),
        )?;
        if retained.as_deref() != Some(expected.as_slice()) {
            return Err(Rejection::Conflict.into());
        }
        Ok(())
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

    pub(super) fn verify_accepted(&self, tx: &Connection, consumer: &InvocationId) -> Result<()> {
        self.read_accepted_input(tx, consumer).map(|_| ())
    }

    pub(super) fn read_accepted_input(
        &self,
        tx: &Connection,
        consumer: &InvocationId,
    ) -> Result<Option<(Receipt, ResolvedInput)>> {
        let commit: Option<String> = tx
            .query_row(
                "SELECT commit_id FROM accepted WHERE (run,revision,task) = (?1,?2,?3)",
                params![consumer.run, consumer.revision, consumer.task],
                |r| r.get(0),
            )
            .optional()?;
        let Some(commit) = commit else {
            return Ok(None);
        };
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
        )?;
        Ok(Some((receipt, resolved)))
    }
}

pub(super) fn retain_origin_admission_link(
    tx: &Connection,
    input: &LocalNamedInput,
    expected: &Receipt,
    fence: &Fence,
    predecessors: &[PredecessorEvidence],
) -> Result<ResolvedInput> {
    let resolved = input.resolve(tx, predecessors)?;
    if &resolved.receipt != expected
        || resolved.receipt.completion.fence.deployment != fence.deployment
    {
        return Err(Rejection::Conflict.into());
    }
    let canonical = input.admission_link(fence, &resolved)?;
    if tx.execute(
        "UPDATE attempt SET named_input = ?2 WHERE id = ?1 AND named_input IS NULL",
        params![fence.attempt, canonical],
    )? != 1
    {
        return Err(CommandError::Format);
    }
    Ok(resolved)
}

pub type NamedSubmission<'a> = (
    &'a Invocation,
    &'a NamedReturnContract,
    &'a [(&'a Invocation, &'a LocalNamedInput)],
);

#[doc(hidden)]
pub struct LocalNamedConsumer {
    admission: Admission,
    input: LocalNamedInput,
    resolved: ResolvedInput,
}
impl LocalNamedConsumer {
    /// Bind the original receipt and selected slot resolved by the native
    /// claim. These fields are runner state, not completion authority.
    #[doc(hidden)]
    pub fn from_stock_admission(
        admission: Admission,
        input: LocalNamedInput,
        receipt: Receipt,
        codec: ObjectCodec,
        reference: ArtifactRef,
    ) -> Self {
        Self {
            admission,
            input,
            resolved: ResolvedInput {
                receipt,
                codec,
                reference,
            },
        }
    }

    pub fn admission(&self) -> &Admission {
        &self.admission
    }
    pub fn argument(&self) -> (&ObjectCodec, &ArtifactRef) {
        (&self.resolved.codec, &self.resolved.reference)
    }

    pub fn parameter(&self) -> &str {
        self.input.parameter()
    }

    pub fn expected_completion(
        &self,
        bundle: Option<&ResultBundle>,
        failure: Option<AttemptFailure>,
    ) -> Completion {
        super::local_named_attempt::completion(
            &self.admission,
            if bundle.is_some() {
                OutcomeStatus::Succeeded
            } else {
                OutcomeStatus::Failed
            },
            bundle.map_or_else(
                || failure.map_or_else(local_preview::failed_outcome, AttemptFailure::digest),
                ResultBundle::outcome_digest,
            ),
        )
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
        let stored = read_invocation(tx, &self.admission.invocation.id)?.ok_or(Rejection::Stale)?;
        if stored.placement.is_some()
            && !ordinary_inputs::read_named(tx)?
                .is_some_and(|plan| plan.matches_consumer(&stored.invocation.id, &self.input))
        {
            return Err(Rejection::Conflict.into());
        }
        self.input
            .verify_pins(tx, &self.admission.invocation, stored.placement.as_deref())?;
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
                origin: NamedConsumerOrigin::ImportFree(&origin),
                producer,
                resolved: &mut resolved,
            },
        )?;
        match (admission, resolved) {
            (Some(admission), Some(resolved)) => Ok(Some(LocalNamedOriginConsumer {
                admission,
                origin,
                resolved,
                exchange: ConsumerExchange::Pending,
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
        if !attempt.origin.matches_consumer(&tx, true)? {
            return Err(Rejection::Conflict.into());
        }
        attempt.verify_input(&tx)?;
        tx.commit()?;
        Ok(attempt.origin.consumer_selection())
    }

    /// Burn the private runner's one exchange before it hands the frame to
    /// the child. An unknown exchange leaves this claim unresolved.
    #[doc(hidden)]
    pub fn begin_local_named_origin_consumer_exchange(
        &self,
        attempt: &mut LocalNamedOriginConsumer<'_>,
    ) -> Result<()> {
        require(matches!(attempt.exchange, ConsumerExchange::Pending))?;
        self.verify_local_named_origin_consumer(attempt)?;
        attempt.exchange = ConsumerExchange::Started;
        Ok(())
    }

    /// The trusted runner calls this once with its actual exchange's parsed
    /// scalar reply. Missing or malformed replies do not authorize completion.
    #[doc(hidden)]
    pub fn complete_local_named_origin_consumer(
        &mut self,
        attempt: &mut LocalNamedOriginConsumer<'_>,
        bundle: ResultBundle,
    ) -> Result<Receipt> {
        require(matches!(attempt.exchange, ConsumerExchange::Started))?;
        attempt.exchange = ConsumerExchange::Finished(None);
        require(bundle.is_inline_ordinary() && bundle.workspace() == local_preview::NAMESPACE)?;
        attempt.exchange = ConsumerExchange::Finished(Some(bundle));
        self.finish_local_named_origin_consumer(attempt, false)
    }

    /// Resolve only the already committed exact outcome of the original
    /// exchange. This cannot publish an absent receipt or run a child.
    #[doc(hidden)]
    pub fn replay_local_named_origin_consumer(
        &mut self,
        attempt: &LocalNamedOriginConsumer<'_>,
    ) -> Result<Receipt> {
        self.finish_local_named_origin_consumer(attempt, true)
    }

    fn finish_local_named_origin_consumer(
        &mut self,
        attempt: &LocalNamedOriginConsumer<'_>,
        replay_only: bool,
    ) -> Result<Receipt> {
        let ConsumerExchange::Finished(Some(bundle)) = &attempt.exchange else {
            return Err(Rejection::Conflict.into());
        };
        let completion = super::local_named_attempt::completion(
            &attempt.admission,
            OutcomeStatus::Succeeded,
            bundle.outcome_digest(),
        );
        self.complete_with(
            &completion,
            Some(bundle),
            None,
            None,
            false,
            None,
            Some(super::local_named_attempt::Authority::OriginConsumer {
                attempt,
                replay_only,
            }),
        )
    }

    #[doc(hidden)]
    pub fn submit_local_named_dependency(
        &mut self,
        producer: &Invocation,
        contract: &NamedReturnContract,
        consumer: &Invocation,
        input: &LocalNamedInput,
    ) -> Result<()> {
        require(consumer.output_contract == local_preview::output_contract())?;
        require(super::named_returns::local_shape(contract))?;
        self.submit_local_named_dependencies(producer, contract, &[(consumer, input)], None, false)
    }

    #[doc(hidden)]
    pub fn submit_stock_named_dependencies(
        &mut self,
        producer: &Invocation,
        contract: &NamedReturnContract,
        dependencies: &[(&Invocation, &LocalNamedInput)],
    ) -> Result<()> {
        require(
            dependencies
                .iter()
                .all(|(consumer, _)| consumer.output_contract == local_preview::output_contract()),
        )?;
        require(Self::supports_stock_named_slots(contract.slots()))?;
        self.submit_local_named_dependencies(producer, contract, dependencies, None, true)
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
        require(super::named_returns::local_shape(contract))?;
        let canonical = super::executable_origin::named_pin(submission)?;
        self.submit_local_named_dependencies(
            producer,
            contract,
            &[(consumer, input)],
            Some((expected, &canonical)),
            false,
        )
    }

    /// Retain just the pending invocations and provenance, or replay the same
    /// pair without source, SDK, worker or artifact access.
    #[doc(hidden)]
    pub fn submit_sdk_named_origin(
        &mut self,
        expected: &Deployment,
        origin: &SdkNamedOrigin,
    ) -> Result<()> {
        let (producer, contract) = origin.producer();
        let (consumer, input) = origin.consumer();
        require(sdk_shape(contract, input.slot()))?;
        self.submit_local_named_dependencies(
            producer,
            contract,
            &[(consumer, input)],
            Some((expected, origin.canonical_bytes())),
            false,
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

    // Callers validate the consumer's completion contract before entering the
    // shared transaction. Here the named input and native edge are the same
    // for both output shapes.
    fn submit_local_named_dependencies(
        &mut self,
        producer: &Invocation,
        contract: &NamedReturnContract,
        dependencies: &[(&Invocation, &LocalNamedInput)],
        origin: Option<(&Deployment, &[u8])>,
        stock: bool,
    ) -> Result<()> {
        require(self.deployment.namespace == local_preview::NAMESPACE)?;
        let stock_plan = if stock {
            require(origin.is_none())?;
            Some(ordinary_inputs::StockNamed::new(
                &producer.id,
                dependencies,
            )?)
        } else {
            require(dependencies.len() == 1)?;
            None
        };
        let &(consumer, input) = dependencies.first().ok_or(Rejection::Invalid)?;
        self.write(|tx, deployment| {
            if let Some((expected, canonical)) = origin {
                super::executable_origin::require_deployment(deployment, expected)?;
                if super::executable_origin::matches_named(
                    tx, producer, contract, consumer, input, canonical,
                )? {
                    return Ok(());
                }
            }
            local_preview::require_fresh(tx)?;
            Self::write_named_dependencies(
                tx,
                deployment,
                (producer, contract, dependencies),
                None,
            )?;
            if let Some(plan) = stock_plan {
                plan.pin(tx)?;
            }
            if let Some((_, canonical)) = origin {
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

    /// Submit exact named rows inside the caller's fresh graph transaction.
    pub(super) fn write_named_dependencies(
        tx: &Connection,
        deployment: &Deployment,
        (producer, contract, dependencies): NamedSubmission<'_>,
        placements: Option<&BTreeMap<&str, &[u8]>>,
    ) -> Result<()> {
        let binding = |task: &str| {
            placements
                .map(|entries| entries.get(task).copied().ok_or(Rejection::Invalid))
                .transpose()
        };
        let producer_pin = if placements.is_some() {
            placement::CompletionPin::PlacedNamedPreview(contract)
        } else {
            placement::CompletionPin::NamedPreview(contract)
        };
        Self::prepare_bound_submission(
            producer,
            binding(&producer.id.task)?,
            &[],
            None,
            None,
            Some(producer_pin),
        )?(tx, deployment)?;
        for &(consumer, input) in dependencies {
            require(
                producer.id == input.producer
                    && input.matches_edge(consumer)
                    && contract.task() == input.port.owner()
                    && contract.slots().contains_key(input.slot()),
            )?;
            let placement = binding(&consumer.id.task)?;
            Self::prepare_bound_submission(
                consumer,
                placement,
                std::slice::from_ref(&input.producer.task),
                None,
                None,
                Some(placement::CompletionPin::NamedConsumer),
            )?(tx, deployment)?;
            input.verify_edge_pins(tx, consumer, placement)?;
        }
        Ok(())
    }

    #[doc(hidden)]
    pub fn verify_local_named_dependency(
        &self,
        producer: &Invocation,
        contract: &NamedReturnContract,
        consumer: &Invocation,
        input: &LocalNamedInput,
    ) -> Result<Vec<local_preview::TaskSnapshot>> {
        require(super::named_returns::local_shape(contract))?;
        self.verify_named_dependencies(producer, contract, &[(consumer, input)], false)
    }

    #[doc(hidden)]
    pub fn verify_stock_named_dependencies(
        &self,
        producer: &Invocation,
        contract: &NamedReturnContract,
        dependencies: &[(&Invocation, &LocalNamedInput)],
    ) -> Result<Vec<local_preview::TaskSnapshot>> {
        self.verify_named_dependencies(producer, contract, dependencies, true)
    }

    fn verify_named_dependencies(
        &self,
        producer: &Invocation,
        contract: &NamedReturnContract,
        dependencies: &[(&Invocation, &LocalNamedInput)],
        stock: bool,
    ) -> Result<Vec<local_preview::TaskSnapshot>> {
        let tx = self.conn.unchecked_transaction()?;
        require_active(&tx, &self.deployment)?;
        let snapshot =
            Self::verify_named_dependencies_at(&tx, producer, contract, dependencies, stock)?;
        tx.commit()?;
        Ok(snapshot)
    }

    pub(super) fn verify_named_dependencies_at(
        tx: &Connection,
        producer: &Invocation,
        contract: &NamedReturnContract,
        dependencies: &[(&Invocation, &LocalNamedInput)],
        stock: bool,
    ) -> Result<Vec<local_preview::TaskSnapshot>> {
        if stock
            && ordinary_inputs::read_named(tx)?
                != Some(ordinary_inputs::StockNamed::new(
                    &producer.id,
                    dependencies,
                )?)
        {
            return Err(Rejection::Conflict.into());
        }
        let (_, snapshot) = Self::read_local_preview(tx)?;
        if snapshot.len() != dependencies.len() + 1
            || super::executable_origin::guarded(tx, &producer.id)?
            || super::named_returns::read_contract(tx, &producer.id)?.as_ref() != Some(contract)
        {
            return Err(Rejection::Conflict.into());
        }
        super::preview_retry::verify_pins(tx, producer, &[], None, None)?;
        for &(consumer, input) in dependencies {
            require(
                producer.id == input.producer
                    && !super::executable_origin::guarded(tx, &consumer.id)?
                    && contract.task() == input.port.owner()
                    && contract.slots().contains_key(input.slot()),
            )?;
            input.verify_pins(tx, consumer, None)?;
            input.verify_accepted(tx, &consumer.id)?;
        }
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
        self.claim_named_consumer(invocation, input, worker, lease_ms, false)
    }

    #[doc(hidden)]
    pub fn claim_stock_named_consumer(
        &mut self,
        invocation: &Invocation,
        input: &LocalNamedInput,
        worker: &str,
        lease_ms: u32,
    ) -> Result<Option<LocalNamedConsumer>> {
        self.claim_named_consumer(invocation, input, worker, lease_ms, true)
    }

    fn claim_named_consumer(
        &mut self,
        invocation: &Invocation,
        input: &LocalNamedInput,
        worker: &str,
        lease_ms: u32,
        stock: bool,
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
                stock,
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
        failure: Option<AttemptFailure>,
    ) -> Result<Receipt> {
        let completion = attempt.expected_completion(bundle, failure);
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

    #[doc(hidden)]
    pub fn retains_local_named_consumer(
        &self,
        attempt: &LocalNamedConsumer,
        bundle: Option<&ResultBundle>,
        failure: Option<AttemptFailure>,
    ) -> Result<bool> {
        let expected = attempt.expected_completion(bundle, failure);
        let tx = self.conn.unchecked_transaction()?;
        let found = lookup(&tx, &self.deployment.namespace, &expected.commit)?
            .is_some_and(|receipt| receipt.completion == expected);
        if found {
            verify_link(
                &tx,
                &expected.commit,
                &attempt.check(&tx, &expected, bundle)?,
            )?;
        }
        tx.commit()?;
        Ok(found)
    }
}

fn sdk_shape(contract: &NamedReturnContract, _slot: &str) -> bool {
    #[cfg(feature = "named-decoder-fixture")]
    if _slot == "right" && super::named_returns::reviewed_sdk_shape(contract) {
        return true;
    }
    super::named_returns::local_shape(contract)
}
