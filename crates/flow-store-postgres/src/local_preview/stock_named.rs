//! Bounded named JSON graphs in a dedicated local preview.
use super::*;
use flow_model::{
    artifact_ref::ArtifactRef,
    ordinary_object::{CodecId, ObjectCodec},
    result_bundle::{NamedReturnBundle, NamedReturnContract},
};
use serde::{Deserialize, Serialize};

#[cfg(target_os = "linux")]
use flow_store::native_task::{
    LocalNamedAttempt, LocalNamedConsumer, LocalNamedInput, NamedSubmission,
};

const PAIR_PREFIX: &[u8] = br#"{"stock_named":"#;
const FANOUT_PREFIX: &[u8] = br#"{"stock_named_fanout":"#;

pub(super) fn has_prefix(bytes: &[u8]) -> bool {
    bytes.starts_with(PAIR_PREFIX) || bytes.starts_with(FANOUT_PREFIX)
}

// Keep the existing pair encoding for retained history and passive copies.
#[derive(Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum EncodedPin {
    StockNamed(Pair),
    StockNamedFanout(Pin),
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Pair {
    producer: InvocationId,
    consumer: String,
    parameter: String,
    slot: String,
}

#[derive(Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Pin {
    producer: InvocationId,
    consumers: BTreeMap<String, Binding>,
}

#[derive(Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Binding {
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
    fn has_distinct_slots(&self) -> bool {
        self.consumers
            .values()
            .map(|binding| &binding.slot)
            .collect::<BTreeSet<_>>()
            .len()
            == self.consumers.len()
    }

    #[cfg(target_os = "linux")]
    fn new(
        producer: &Invocation,
        contract: &NamedReturnContract,
        dependencies: &[(&Invocation, &LocalNamedInput)],
    ) -> Result<Self, Error> {
        validate_producer(producer, contract)?;
        validate((1..=2).contains(&dependencies.len()))?;
        let mut pin = Self {
            producer: producer.id.clone(),
            consumers: BTreeMap::new(),
        };
        for (consumer, input) in dependencies {
            let binding = Binding {
                parameter: input.parameter().into(),
                slot: input.slot().into(),
            };
            validate(input.producer() == &pin.producer && input.matches_edge(consumer))?;
            binding.validate(&pin.producer, contract, consumer)?;
            validate(
                pin.consumers
                    .insert(consumer.id.task.clone(), binding)
                    .is_none(),
            )?;
        }
        Ok(pin)
    }

    fn consumer_id(&self, task: &str) -> InvocationId {
        InvocationId {
            task: task.into(),
            ..self.producer.clone()
        }
    }

    #[cfg(target_os = "linux")]
    fn encode(mut self) -> Result<EncodedPin, Error> {
        if self.consumers.len() == 1 {
            let (consumer, Binding { parameter, slot }) =
                self.consumers.pop_first().ok_or(Error::Invariant)?;
            Ok(EncodedPin::StockNamed(Pair {
                producer: self.producer,
                consumer,
                parameter,
                slot,
            }))
        } else {
            Ok(EncodedPin::StockNamedFanout(self))
        }
    }
}

impl EncodedPin {
    fn normalize(self) -> Result<Pin, Error> {
        match self {
            Self::StockNamed(Pair {
                producer,
                consumer,
                parameter,
                slot,
            }) => Ok(Pin {
                producer,
                consumers: BTreeMap::from([(consumer, Binding { parameter, slot })]),
            }),
            Self::StockNamedFanout(pin) if pin.consumers.len() == 2 => Ok(pin),
            _ => Err(Error::Invariant),
        }
    }
}

#[cfg(target_os = "linux")]
impl Binding {
    fn validate(
        &self,
        producer: &InvocationId,
        contract: &NamedReturnContract,
        consumer: &Invocation,
    ) -> Result<(), Error> {
        validate(
            consumer.output_contract == output_contract()
                && LocalNamedInput::new_stock(&self.parameter, producer, contract, &self.slot)
                    .is_ok_and(|input| input.matches_edge(consumer)),
        )
    }
}

fn validate_producer(producer: &Invocation, contract: &NamedReturnContract) -> Result<(), Error> {
    let empty = flow_store::native_task::local_preview::input_bindings_digest(&BTreeMap::new())
        .map_err(|_| Error::Invariant)?;
    validate(
        producer.id.run == RUN
            && valid_digest(&producer.id.revision)
            && producer.inputs == empty
            && named_returns::evidence::matches_invocation(contract, producer)
            && json_pair(contract),
    )
}

#[cfg(target_os = "linux")]
pub(super) fn validate_placed_submission(
    tasks: &[PreviewSubmission<'_>],
    (producer, contract, dependencies): NamedSubmission<'_>,
) -> Result<(), Error> {
    flow_model::preview_submission::validate_named_preview_plan(tasks, producer)?;
    let pin = Pin::new(producer, contract, dependencies)?;
    validate(
        pin.has_distinct_slots()
            && tasks.len() == dependencies.len() + 1
            && tasks.iter().all(|task| {
                task.retry.is_none()
                    && if task.invocation == producer {
                        task.predecessors.is_empty()
                    } else {
                        task.predecessors == [producer.id.task.as_str()]
                            && dependencies
                                .iter()
                                .any(|(consumer, _)| task.invocation == *consumer)
                    }
            }),
    )
}

#[cfg(target_os = "linux")]
pub(super) fn insert(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    (producer, contract, dependencies): NamedSubmission<'_>,
    placements: Option<&BTreeMap<String, Vec<u8>>>,
) -> Result<(), Error> {
    let pin = Pin::new(producer, contract, dependencies)?;
    let binding = |task: &str| {
        placements
            .map(|entries| {
                entries
                    .get(task)
                    .map(Vec::as_slice)
                    .ok_or(Rejection::Invalid)
            })
            .transpose()
    };
    validate(placement::submit_bound_in(
        tx,
        producer,
        binding(&producer.id.task)?,
        &[],
        None,
        None,
        Some(placement::CompletionPin::StockNamed {
            contract,
            placed: placements.is_some(),
        }),
    )?)?;
    for (consumer, _) in dependencies {
        validate(placement::submit_bound_in(
            tx,
            consumer,
            binding(&consumer.id.task)?,
            std::slice::from_ref(&producer.id.task),
            None,
            None,
            Some(placement::CompletionPin::PreviewRetry(None)),
        )?)?;
    }
    ordinary_inputs::write(tx, &pin.encode()?)?;
    read_execution(tx, deployment)?.ok_or(Error::Invariant)?;
    Ok(())
}

impl Retained {
    #[cfg(target_os = "linux")]
    pub(super) fn verify_expected(
        &self,
        producer: &Invocation,
        contract: &NamedReturnContract,
        dependencies: &[(&Invocation, &LocalNamedInput)],
    ) -> Result<(), Error> {
        if &self.contract != contract || self.pin != Pin::new(producer, contract, dependencies)? {
            return Err(Rejection::Conflict.into());
        }
        Ok(())
    }

    pub(super) fn producer_name(&self) -> &str {
        &self.pin.producer.task
    }

    pub(super) fn revision(&self) -> &str {
        &self.pin.producer.revision
    }

    pub(super) fn is_producer(&self, id: &InvocationId) -> bool {
        self.pin.producer == *id
    }

    pub(super) fn consumer_id(&self, task: &str) -> Result<InvocationId, Error> {
        validate(self.pin.consumers.contains_key(task))?;
        Ok(self.pin.consumer_id(task))
    }

    pub(super) fn ancestry_binding(&self, id: &InvocationId) -> Result<(&str, &str, &str), Error> {
        let binding = self.binding(id)?;
        Ok((self.producer_name(), &binding.parameter, &binding.slot))
    }

    fn binding(&self, id: &InvocationId) -> Result<&Binding, Error> {
        self.pin
            .consumers
            .get(&id.task)
            .filter(|_| {
                id.run == self.pin.producer.run && id.revision == self.pin.producer.revision
            })
            .ok_or(Rejection::Conflict.into())
    }

    fn resolve(
        &self,
        tx: &mut impl TransactionSql,
        deployment: &Deployment,
        binding: &Binding,
        evidence: &[PredecessorEvidence],
    ) -> Result<Resolved, Error> {
        let [edge] = evidence else {
            return Err(Error::Invariant);
        };
        let slot = &binding.slot;
        let producer = &self.pin.producer;
        let (receipt, bundle) = named_returns::read_local_accepted(tx, &edge.commit, deployment)?
            .ok_or(Error::Invariant)?;
        let completion = &receipt.completion;
        if edge.task != producer.task
            || completion.fence.invocation != *producer
            || completion.outcome != edge.outcome
        {
            return Err(Error::Invariant);
        }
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
        // The immutable consumer invocation selects the slot, and its
        // same-revision predecessor has exactly one accepted success.
        let binding = self.binding(consumer)?;
        let evidence =
            predecessors::successful(tx, consumer, std::slice::from_ref(&self.pin.producer.task))?
                .ok_or(Error::Invariant)?;
        self.resolve(tx, deployment, binding, &evidence)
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

// The fence's incarnation is its worker's recorded registration. A receipt
// accepted before a deliberate restore activation keeps that incarnation.
fn exact_fence(completion: &Completion, deployment: &Deployment, id: &InvocationId) -> bool {
    completion.fence.deployment.namespace == deployment.namespace
        && completion.fence.invocation == *id
        && completion.fence.epoch == 1
        && completion.commit == format!("local:{}", completion.fence.attempt)
}

pub(super) fn read(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
) -> Result<Option<Retained>, Error> {
    read_plan(tx, deployment, false)
}

pub(super) fn read_execution(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
) -> Result<Option<Retained>, Error> {
    read_plan(tx, deployment, true)
}

fn read_plan(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    allow_placed: bool,
) -> Result<Option<Retained>, Error> {
    let Some(bytes) = ordinary_inputs::read_bytes(tx)?.filter(|bytes| has_prefix(bytes)) else {
        return Ok(None);
    };
    let encoded: EncodedPin = serde_json::from_slice(&bytes).map_err(|_| Error::Invariant)?;
    if serde_json::to_vec(&encoded).map_err(|_| Error::Invariant)? != bytes
        || deployment.namespace != NAMESPACE
        || has_link(tx)?
        || ordinary_object::read(tx, deployment)?.is_some()
    {
        return Err(Error::Invariant);
    }
    let pin = encoded.normalize()?;
    let head = placement::read_head_state(tx)?.preview_revision()?;
    if head.is_some() {
        require_preview_socket(tx)?;
        if !allow_placed || !pin.has_distinct_slots() {
            return Err(Error::Invariant);
        }
    }
    if tx
        .query_one(
            "SELECT count(*) FROM (SELECT 1 FROM flow_native_v1.invocation LIMIT 4) i",
            &[],
        )?
        .try_get::<_, i64>(0)?
        != 1 + pin.consumers.len() as i64
    {
        return Err(Error::Invariant);
    }
    let producer = &pin.producer;
    let contract = named_returns::read_contract(tx, producer)?.ok_or(Error::Invariant)?;
    let root = read_invocation(tx, producer, false)?.ok_or(Error::Invariant)?;
    if !ordinary_member(&root, &[], head)? {
        return Err(Error::Invariant);
    }
    validate_producer(&root.invocation, &contract).map_err(|_| Error::Invariant)?;
    #[cfg(target_os = "linux")]
    {
        for (task, binding) in &pin.consumers {
            let consumer = pin.consumer_id(task);
            let follower = read_invocation(tx, &consumer, false)?.ok_or(Error::Invariant)?;
            if named_returns::read_raw(tx, &consumer)?.is_some()
                || !ordinary_member(&follower, std::slice::from_ref(&producer.task), head)?
            {
                return Err(Error::Invariant);
            }
            binding
                .validate(producer, &contract, &follower.invocation)
                .map_err(|_| Error::Invariant)?;
        }
        Ok(Some(Retained { pin, contract }))
    }
    #[cfg(not(target_os = "linux"))]
    Err(Error::UnsupportedFormat)
}

fn ordinary_member(
    invocation: &LockedInvocation,
    predecessors: &[String],
    head: Option<i64>,
) -> Result<bool, Error> {
    Ok(invocation.ordinary
        && invocation.predecessors == predecessors
        && valid_binding(
            &invocation.invocation.id,
            invocation.placement.as_deref(),
            head,
        )?
        && invocation.retry.is_none()
        && invocation.deadline_at_ms.is_none()
        && !invocation.checkpoint_v1
        && (0..=1).contains(&invocation.epoch))
}

pub(crate) fn present(tx: &mut impl TransactionSql) -> Result<bool, Error> {
    attachment(tx).map(|(_, named)| named)
}

fn attachment(tx: &mut impl TransactionSql) -> Result<(bool, bool), Error> {
    if !has_marker(tx)? {
        return Ok((false, false));
    }
    let row = tx.query_one(
        "SELECT linked, COALESCE(substring(ordinary_input_bindings FOR $1) = $2
                         OR substring(ordinary_input_bindings FOR $3) = $4, false)
             FROM flow_native_v1.local_preview_v1 WHERE singleton",
        &[
            &(PAIR_PREFIX.len() as i32),
            &PAIR_PREFIX,
            &(FANOUT_PREFIX.len() as i32),
            &FANOUT_PREFIX,
        ],
    )?;
    Ok((row.try_get(0)?, row.try_get(1)?))
}

fn route_plan(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    id: &InvocationId,
) -> Result<Option<Retained>, Error> {
    // Avoid decoding or fetching ordinary input maps on scalar commands.
    if id.run != RUN {
        return Ok(None);
    }
    let (linked, stock) = attachment(tx)?;
    if linked {
        // Linked artifacts (including the normalized named consumer) have
        // their source authority in the manifest, not a same-revision edge.
        rerun_target::read_validated_link(tx)?.ok_or(Error::Invariant)?;
    }
    if !stock {
        return Ok(None);
    }
    read_execution(tx, deployment)?
        .ok_or(Error::Invariant)
        .map(Some)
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
            if plan.is_producer(id) {
                Ok(None)
            } else {
                plan.resolve(tx, deployment, plan.binding(id)?, evidence)
                    .map(Some)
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
        Pin::new(producer, contract, dependencies)?;
        self.command(|tx| {
            prepare_fresh_plan(tx, &self.deployment)?;
            require_unlinked_preview(tx, &self.deployment)?;
            insert(
                tx,
                &self.deployment,
                (producer, contract, dependencies),
                None,
            )
        })
    }

    #[doc(hidden)]
    pub fn verify_stock_named_dependencies(
        &self,
        producer: &Invocation,
        contract: &NamedReturnContract,
        dependencies: &[(&Invocation, &LocalNamedInput)],
    ) -> Result<Vec<TaskSnapshot>, Error> {
        self.inspect_preview(|tx| {
            let retained = read(tx, &self.deployment)?.ok_or(Rejection::Conflict)?;
            retained.verify_expected(producer, contract, dependencies)?;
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
