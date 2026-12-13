//! One unconfigured named JSON pair in a dedicated local preview.
use super::*;
use flow_model::{
    artifact_ref::ArtifactRef,
    ordinary_object::{CodecId, ObjectCodec},
    result_bundle::{NamedReturnBundle, NamedReturnContract},
};
use serde::{Deserialize, Serialize};

#[cfg(target_os = "linux")]
use flow_store::native_task::{LocalNamedAttempt, LocalNamedConsumer, LocalNamedInput};

pub(super) const PREFIX: &[u8] = br#"{"stock_named":"#;

#[derive(Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Pin {
    stock_named: Plan,
}

#[derive(Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Plan {
    producer: InvocationId,
    consumer: String,
    parameter: String,
    slot: String,
}

#[derive(PartialEq, Eq)]
pub(super) struct Retained {
    pin: Pin,
    pub(super) contract: NamedReturnContract,
}

pub(crate) type Resolved = (Receipt, ObjectCodec, ArtifactRef);

pub(super) fn json_pair(contract: &NamedReturnContract) -> bool {
    NamedReturnContract::is_builtin_pair(contract.slots())
        && contract
            .slots()
            .values()
            .all(|codec| codec.id == CodecId::Json)
}

impl Pin {
    #[cfg(target_os = "linux")]
    fn new(
        producer: &Invocation,
        contract: &NamedReturnContract,
        consumer: &Invocation,
        input: &LocalNamedInput,
    ) -> Result<Self, Error> {
        validate(
            producer.id.run == RUN
                && valid_digest(&producer.id.revision)
                && producer.inputs == empty_inputs()?
                && named_returns::evidence::matches_invocation(contract, producer)
                && json_pair(contract)
                && input.producer() == &producer.id
                && input.matches_edge(consumer)
                && consumer.output_contract == output_contract()
                && LocalNamedInput::new_stock(
                    input.parameter(),
                    &producer.id,
                    contract,
                    input.slot(),
                )
                .is_ok_and(|rebuilt| rebuilt.digest() == input.digest()),
        )?;
        Ok(Self {
            stock_named: Plan {
                producer: producer.id.clone(),
                consumer: consumer.id.task.clone(),
                parameter: input.parameter().into(),
                slot: input.slot().into(),
            },
        })
    }
}

fn empty_inputs() -> Result<String, Error> {
    flow_store::native_task::local_preview::input_bindings_digest(&BTreeMap::new())
        .map_err(|_| Error::Invariant)
}

impl Retained {
    pub(super) fn producer_name(&self) -> &str {
        &self.pin.stock_named.producer.task
    }

    pub(super) fn is_producer(&self, id: &InvocationId) -> bool {
        self.pin.stock_named.producer == *id
    }

    pub(super) fn consumer_id(&self) -> InvocationId {
        InvocationId {
            task: self.pin.stock_named.consumer.clone(),
            ..self.pin.stock_named.producer.clone()
        }
    }

    pub(super) fn ancestry_binding(&self) -> (&str, &str, &str) {
        let plan = &self.pin.stock_named;
        (&plan.producer.task, &plan.parameter, &plan.slot)
    }

    fn check_member(&self, id: &InvocationId) -> Result<(), Error> {
        if !self.is_producer(id) && self.consumer_id() != *id {
            return Err(Rejection::Conflict.into());
        }
        Ok(())
    }

    fn resolve(
        &self,
        tx: &mut impl TransactionSql,
        deployment: &Deployment,
        evidence: &[PredecessorEvidence],
    ) -> Result<Resolved, Error> {
        let [edge] = evidence else {
            return Err(Error::Invariant);
        };
        let producer = &self.pin.stock_named.producer;
        let (receipt, bundle) = named_returns::read_local_accepted(tx, &edge.commit, deployment)?
            .ok_or(Error::Invariant)?;
        let completion = &receipt.completion;
        if edge.task != producer.task
            || completion.fence.invocation != *producer
            || completion.outcome != edge.outcome
        {
            return Err(Error::Invariant);
        }
        let slot = &self.pin.stock_named.slot;
        let codec = self.contract.slots().get(slot).ok_or(Error::Invariant)?;
        let reference = bundle
            .proposal()
            .slots()
            .get(slot)
            .ok_or(Error::Invariant)?;
        Ok((receipt, codec.clone(), reference.clone()))
    }

    pub(super) fn check_accepted_consumer(
        &self,
        tx: &mut impl TransactionSql,
        deployment: &Deployment,
        commit: &str,
        id: &InvocationId,
    ) -> Result<(), Error> {
        let receipt = lookup_receipt(tx, commit, &deployment.namespace)?.ok_or(Error::Invariant)?;
        if !exact_fence(&receipt.completion, deployment, id) {
            return Err(Error::Invariant);
        }
        self.accepted_argument(tx, deployment, id)?;
        Ok(())
    }

    pub(super) fn accepted_argument(
        &self,
        tx: &mut impl TransactionSql,
        deployment: &Deployment,
        consumer: &InvocationId,
    ) -> Result<Resolved, Error> {
        let evidence = predecessors::successful(
            tx,
            consumer,
            std::slice::from_ref(&self.pin.stock_named.producer.task),
        )?
        .ok_or(Error::Invariant)?;
        self.resolve(tx, deployment, &evidence)
    }

    pub(super) fn check_producer_failure(
        &self,
        tx: &mut impl TransactionSql,
        deployment: &Deployment,
        commit: &str,
        id: &InvocationId,
    ) -> Result<(), Error> {
        let receipt = lookup_receipt(tx, commit, &deployment.namespace)?.ok_or(Error::Invariant)?;
        if !self.is_producer(id) || !exact_fence(&receipt.completion, deployment, id) {
            return Err(Error::Invariant);
        }
        Ok(())
    }
}

fn exact_fence(completion: &Completion, deployment: &Deployment, id: &InvocationId) -> bool {
    completion.fence.deployment == *deployment
        && completion.fence.invocation == *id
        && completion.fence.epoch == 1
        && completion.commit == format!("local:{}", completion.fence.attempt)
}

pub(super) fn read(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
) -> Result<Option<Retained>, Error> {
    let Some(bytes) = ordinary_inputs::read_bytes(tx)?.filter(|bytes| bytes.starts_with(PREFIX))
    else {
        return Ok(None);
    };
    let pin: Pin = serde_json::from_slice(&bytes).map_err(|_| Error::Invariant)?;
    if serde_json::to_vec(&pin).map_err(|_| Error::Invariant)? != bytes
        || deployment.namespace != NAMESPACE
        || has_link(tx)?
        || placement::read_head_state(tx)?
            .preview_revision()?
            .is_some()
        || ordinary_object::read(tx, deployment)?.is_some()
        || tx
            .query_one(
                "SELECT count(*) FROM (SELECT 1 FROM flow_native_v1.invocation LIMIT 3) i",
                &[],
            )?
            .try_get::<_, i64>(0)?
            != 2
    {
        return Err(Error::Invariant);
    }
    let producer = &pin.stock_named.producer;
    let contract = named_returns::read_contract(tx, producer)?.ok_or(Error::Invariant)?;
    let root = read_invocation(tx, producer, false)?.ok_or(Error::Invariant)?;
    let retained = Retained { pin, contract };
    let consumer = retained.consumer_id();
    let follower = read_invocation(tx, &consumer, false)?.ok_or(Error::Invariant)?;
    if named_returns::read_raw(tx, &consumer)?.is_some()
        || !ordinary_member(&root, &[])
        || !ordinary_member(&follower, std::slice::from_ref(&root.invocation.id.task))
    {
        return Err(Error::Invariant);
    }
    #[cfg(target_os = "linux")]
    {
        let binding = &retained.pin.stock_named;
        let input = LocalNamedInput::new_stock(
            &binding.parameter,
            &binding.producer,
            &retained.contract,
            &binding.slot,
        )
        .map_err(|_| Error::Invariant)?;
        if Pin::new(
            &root.invocation,
            &retained.contract,
            &follower.invocation,
            &input,
        )
        .map_err(|_| Error::Invariant)?
            != retained.pin
        {
            return Err(Error::Invariant);
        }
        Ok(Some(retained))
    }
    #[cfg(not(target_os = "linux"))]
    Err(Error::UnsupportedFormat)
}

fn ordinary_member(invocation: &LockedInvocation, predecessors: &[String]) -> bool {
    invocation.ordinary
        && invocation.predecessors == predecessors
        && invocation.placement.is_none()
        && invocation.retry.is_none()
        && invocation.deadline_at_ms.is_none()
        && !invocation.checkpoint_v1
        && (0..=1).contains(&invocation.epoch)
}

pub(crate) fn present(tx: &mut impl TransactionSql) -> Result<bool, Error> {
    if !has_marker(tx)? {
        return Ok(false);
    }
    Ok(tx
        .query_one(
            "SELECT COALESCE(substring(ordinary_input_bindings FOR $1) = $2, false)
             FROM flow_native_v1.local_preview_v1 WHERE singleton",
            &[&(PREFIX.len() as i32), &PREFIX],
        )?
        .try_get(0)?)
}

fn route_plan(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    id: &InvocationId,
) -> Result<Option<Retained>, Error> {
    // Avoid decoding or fetching ordinary input maps on scalar commands.
    if id.run != RUN || !present(tx)? {
        return Ok(None);
    }
    read(tx, deployment)?.ok_or(Error::Invariant).map(Some)
}

pub(crate) fn check_claim(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    actual: &LockedInvocation,
    expected: Option<&Invocation>,
    evidence: &[PredecessorEvidence],
) -> Result<Option<Resolved>, Error> {
    let id = &actual.invocation.id;
    let plan = route_plan(tx, deployment, id)?;
    match (plan, expected) {
        (None, None) => Ok(None),
        (Some(plan), Some(expected)) if *expected == actual.invocation && actual.epoch == 0 => {
            plan.check_member(id)?;
            if plan.is_producer(id) {
                Ok(None)
            } else {
                plan.resolve(tx, deployment, evidence).map(Some)
            }
        }
        _ => Err(Rejection::Conflict.into()),
    }
}

pub(crate) fn check_completion(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    completion: &Completion,
    bundle: Option<&flow_model::result_bundle::ResultBundle>,
    named: Option<&NamedReturnBundle>,
    stock_route: bool,
) -> Result<(), Error> {
    let id = &completion.fence.invocation;
    match (route_plan(tx, deployment, id)?, stock_route) {
        (None, false) => Ok(()),
        (Some(plan), true) => {
            plan.check_member(id)?;
            let producer = plan.is_producer(id);
            if !producer {
                // This same-revision success is unique and immutable. Recheck
                // it before settling the consumer, including exact replay.
                plan.accepted_argument(tx, deployment, id)?;
            }
            validate(
                exact_fence(completion, deployment, id)
                    && match completion.status {
                        OutcomeStatus::Succeeded if producer => named.is_some() && bundle.is_none(),
                        OutcomeStatus::Succeeded => {
                            named.is_none()
                                && bundle.is_some_and(|bundle| {
                                    bundle.workspace() == NAMESPACE
                                        && bundle.is_inline_ordinary()
                                        && bundle.outcome_digest() == completion.outcome
                                })
                        }
                        OutcomeStatus::Failed => {
                            bundle.is_none()
                                && named.is_none()
                                && ordinary_object::matches_failure(&completion.outcome)
                        }
                    },
            )
        }
        _ => Err(Rejection::Conflict.into()),
    }
}

#[cfg(target_os = "linux")]
impl PostgresTasks {
    #[doc(hidden)]
    pub fn submit_stock_named_dependencies(
        &mut self,
        producer: &Invocation,
        contract: &NamedReturnContract,
        dependencies: &[(&Invocation, &LocalNamedInput)],
    ) -> Result<(), Error> {
        let [(consumer, input)] = dependencies else {
            return Err(Rejection::Invalid.into());
        };
        let pin = Pin::new(producer, contract, consumer, input)?;
        self.command(|tx| {
            prepare_fresh_plan(tx, &self.deployment)?;
            require_unlinked_preview(tx, &self.deployment)?;
            validate(placement::submit_bound_in(
                tx,
                producer,
                None,
                &[],
                None,
                None,
                Some(placement::CompletionPin::StockNamed(contract)),
            )?)?;
            validate(placement::submit_bound_in(
                tx,
                consumer,
                None,
                std::slice::from_ref(&producer.id.task),
                None,
                None,
                Some(placement::CompletionPin::PreviewRetry(None)),
            )?)?;
            ordinary_inputs::write(tx, &pin)?;
            read(tx, &self.deployment)?.ok_or(Error::Invariant)?;
            Ok(())
        })
    }

    #[doc(hidden)]
    pub fn verify_stock_named_dependencies(
        &self,
        producer: &Invocation,
        contract: &NamedReturnContract,
        dependencies: &[(&Invocation, &LocalNamedInput)],
    ) -> Result<Vec<TaskSnapshot>, Error> {
        let [(consumer, input)] = dependencies else {
            return Err(Rejection::Invalid.into());
        };
        let expected = Pin::new(producer, contract, consumer, input)?;
        self.inspect_preview(|tx| {
            let retained = read(tx, &self.deployment)?.ok_or(Rejection::Conflict)?;
            if retained.pin != expected || &retained.contract != contract {
                return Err(Rejection::Conflict.into());
            }
            snapshot_in(tx, &self.deployment)
        })
    }

    #[doc(hidden)]
    pub fn claim_stock_named_producer(
        &mut self,
        invocation: &Invocation,
        contract: &NamedReturnContract,
        worker: &str,
        lease_ms: u32,
    ) -> Result<Option<LocalNamedAttempt>, Error> {
        validate(
            json_pair(contract)
                && named_returns::evidence::matches_invocation(contract, invocation),
        )?;
        let prepare = LocalNamedAttempt::prepare_stock(contract).map_err(|_| Error::Invariant)?;
        let mut argument = None;
        self.claim_inner(
            &invocation.id,
            worker,
            lease_ms,
            protected::ClaimRoute::StockNamed {
                expected: invocation,
                argument: &mut argument,
            },
        )
        .map(|claim| claim.map(prepare))
    }

    #[doc(hidden)]
    pub fn claim_stock_named_consumer(
        &mut self,
        invocation: &Invocation,
        input: &LocalNamedInput,
        worker: &str,
        lease_ms: u32,
    ) -> Result<Option<LocalNamedConsumer>, Error> {
        validate(
            input.matches_edge(invocation) && invocation.output_contract == output_contract(),
        )?;
        let mut argument = None;
        let Some(admission) = self.claim_inner(
            &invocation.id,
            worker,
            lease_ms,
            protected::ClaimRoute::StockNamed {
                expected: invocation,
                argument: &mut argument,
            },
        )?
        else {
            return Ok(None);
        };
        let (receipt, codec, reference) = argument.ok_or(Error::Invariant)?;
        Ok(Some(LocalNamedConsumer::from_stock_admission(
            admission,
            input.clone(),
            receipt,
            codec,
            reference,
        )))
    }
}
