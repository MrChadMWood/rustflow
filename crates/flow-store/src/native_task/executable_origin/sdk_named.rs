//! Native retention and first producer attempt for an authenticated SDK construction.

use super::super::{
    local_named_attempt::{self, Authority},
    named_return_evidence::Evidence,
};
use super::*;
use crate::ConstructedNamedPlan;
use crate::{
    artifact_verification::named_returns::NamedReturnStorage, native_artifacts::LocalArtifacts,
};
use flow_model::{identity, profile::OperationalProfile};
use flow_model::{ordinary_object::MAX_OBJECT_BYTES, result_bundle::NamedReturnBundle};
mod consumer;
mod status;
pub use consumer::{SdkConsumerAttempt, SdkConsumerResult, SdkConsumerStages};
use serde_json::json;
pub use status::SdkNamedStatus;
use std::{collections::BTreeMap, fs::File, os::fd::OwnedFd, time::Instant};

pub(super) const FORMAT: &str = "rustflow/native-sdk-named-origin/v1";
const MANAGED_RETURN_DOMAIN: &[u8] = b"rustflow/native-sdk-named-managed-return/v1\0";

/// Exact pair derived from the workspace reader's authenticated construction.
/// A first producer claim must still join both retained rows to this proof.
pub struct SdkNamedOrigin {
    canonical: Vec<u8>,
    producer: Invocation,
    contract: NamedReturnContract,
    consumer: Invocation,
    input: LocalNamedInput,
    consumer_codec: ObjectCodec,
}

impl SdkNamedOrigin {
    pub fn new(proof: &ConstructedNamedPlan, profile: &OperationalProfile) -> Result<Self> {
        let plan = proof.plan(profile).map_err(|_| Rejection::Invalid)?;
        Self::from_plan(proof, profile, plan)
    }

    /// Metadata for the private reviewed fixture, not an execution grant.
    #[cfg(feature = "named-decoder-fixture")]
    #[doc(hidden)]
    pub fn reviewed_mixed(
        proof: &ConstructedNamedPlan,
        profile: &OperationalProfile,
        reviewed_id: &str,
    ) -> Result<Self> {
        let plan = proof
            .reviewed_mixed_plan(reviewed_id, profile)
            .map_err(|_| Rejection::Invalid)?;
        Self::from_plan(proof, profile, plan)
    }

    fn from_plan(
        proof: &ConstructedNamedPlan,
        profile: &OperationalProfile,
        plan: flow_core::ordinary_named::NamedPlan<'_>,
    ) -> Result<Self> {
        let construction = proof.construction();
        let environment = &proof.environment()["payload"];
        let source = proof.source().record();
        let edge = NamedEdge {
            producer: plan.producer.path,
            slot: plan.selected_slot,
            consumer: plan.consumer.path,
            parameter: plan.parameter,
        };
        let evidence = json!({
            "workspace": proof.workspace(),
            "construction_id": construction["intent_id"],
            "request_digest": construction["request_digest"],
            "cut": proof.committed_sequence(),
            "definition_id": plan.definition_id,
            "implementation_identity": plan.source_identity,
            "loader": {
                "source_snapshot_id": source["record_id"],
                "source_digest": source["payload"]["original_digest"],
                "source_bytes": source["payload"]["byte_count"],
                "environment_id": plan.environment_id,
                "interpreter_identity": environment["interpreter_identity"],
                "interpreter_digest": environment["interpreter_digest"],
                "abi": environment["abi"],
                "sdk": proof.sdk_bundle(),
            },
            "producer": {"module": plan.module, "qualname": plan.producer.qualname, "slots": plan.slots},
            "consumer": {"module": plan.module, "qualname": plan.consumer.qualname, "codec": plan.consumer_result},
            "edge": edge,
        });
        // Hash the authenticated roles and edge before constructing the
        // invocation-owned contract and port. Neither is part of its own ID.
        let canonical = identity::canonical(&json!([FORMAT, evidence]), profile.limits)
            .map_err(|_| Rejection::Invalid)?;
        require(canonical.len() <= MAX_PIN_BYTES)?;
        Self::from_evidence(canonical, &evidence, profile.limits)
    }

    // Shared lowering for checked construction and passive pin projection.
    // Only the construction path can return an origin to an execution caller.
    fn from_evidence(
        canonical: Vec<u8>,
        evidence: &serde_json::Value,
        limits: Limits,
    ) -> Result<Self> {
        let edge = &evidence["edge"];
        let field = |key: &str| edge[key].as_str().ok_or(Rejection::Invalid);
        let producer_path = field("producer")?;
        let consumer_path = field("consumer")?;
        let slots: BTreeMap<String, ObjectCodec> =
            serde_json::from_value(evidence["producer"]["slots"].clone())
                .map_err(|_| Rejection::Invalid)?;
        let consumer_codec = serde_json::from_value(evidence["consumer"]["codec"].clone())
            .map_err(|_| Rejection::Invalid)?;
        let revision = blob_digest(&canonical);
        let owner = TaskOwner::new(&format!("definition:{revision}"), producer_path, limits)
            .map_err(|_| Rejection::Invalid)?;
        let contract = NamedReturnContract::new(owner, slots.into_iter().collect())
            .map_err(|_| Rejection::Invalid)?;
        let producer = local_invocation(producer_path, &revision, contract.digest());
        let input =
            LocalNamedInput::new_sdk(field("parameter")?, &producer.id, &contract, field("slot")?)?;
        let mut result = MANAGED_RETURN_DOMAIN.to_vec();
        result.extend(
            identity::canonical(&evidence["consumer"]["codec"], limits)
                .map_err(|_| Rejection::Invalid)?,
        );
        let mut consumer = local_invocation(consumer_path, &revision, blob_digest(&result));
        consumer.inputs = input.digest();
        Ok(Self {
            canonical,
            producer,
            contract,
            consumer,
            input,
            consumer_codec,
        })
    }

    pub fn producer(&self) -> (&Invocation, &NamedReturnContract) {
        (&self.producer, &self.contract)
    }

    pub fn consumer(&self) -> (&Invocation, &LocalNamedInput) {
        (&self.consumer, &self.input)
    }

    pub(in crate::native_task) fn canonical_bytes(&self) -> &[u8] {
        &self.canonical
    }

    pub(super) fn matches_producer(&self, conn: &Connection, phase: (i64, &str)) -> Result<bool> {
        matches_named_in_state(
            conn,
            &self.producer,
            &self.contract,
            &self.consumer,
            &self.input,
            &self.canonical,
            phase,
            Some((0, "ready")),
        )
    }

    pub(super) fn matches_consumer_phase(
        &self,
        conn: &Connection,
        phase: (i64, &str),
    ) -> Result<bool> {
        matches_named_in_state(
            conn,
            &self.producer,
            &self.contract,
            &self.consumer,
            &self.input,
            &self.canonical,
            (1, "accepted"),
            Some(phase),
        )
    }
}

/// The original native producer fence, with no execution or acceptance API.
pub struct SdkNamedProducerAttempt<'a> {
    origin: &'a SdkNamedOrigin,
    fence: Fence,
}

/// Evidence from a live native metadata snapshot, not an execution permit.
/// The canonical pin binds the decorated selector and loader identities to
/// the exact two-task graph. The deadline is the currently verified lease.
pub struct SdkNamedProducerEvidence<'a> {
    fence: &'a Fence,
    lease_until_ms: i64,
    origin_pin: &'a [u8],
}

/// The original claim joined to an independently prepared origin. A native
/// snapshot only: a future worker exchange must consume and recheck this join.
pub struct BoundSdkNamedProducer<'a> {
    attempt: SdkNamedProducerAttempt<'a>,
}

impl BoundSdkNamedProducer<'_> {
    pub fn verify(&self, native: &SqliteTaskStore) -> Result<SdkNamedProducerEvidence<'_>> {
        native.verify_sdk_named_producer(&self.attempt)
    }
}

impl SdkNamedProducerEvidence<'_> {
    pub fn fence(&self) -> &Fence {
        self.fence
    }

    pub fn lease_until_ms(&self) -> i64 {
        self.lease_until_ms
    }

    pub fn origin_pin(&self) -> &[u8] {
        self.origin_pin
    }
}

/// Attempt-owned producer extents, lent in canonical contract order.
pub struct SdkProducerStages<'a> {
    bound: BoundSdkNamedProducer<'a>,
    stages: BTreeMap<String, File>,
}

pub struct SdkProducerResult<'a> {
    bound: BoundSdkNamedProducer<'a>,
    bundle: NamedReturnBundle,
}

impl<'a> BoundSdkNamedProducer<'a> {
    pub fn lend(self, native: &SqliteTaskStore) -> Result<(SdkProducerStages<'a>, Vec<OwnedFd>)> {
        self.verify(native)?;
        let stages = local_named_attempt::prepare_stages(&self.attempt.origin.contract)?;
        let writers = local_named_attempt::stage_writers(&stages)
            .map_err(|_| CommandError::Artifact(Error("NAMED_STAGE_DUP")))?;
        self.verify(native)?;
        Ok((
            SdkProducerStages {
                bound: self,
                stages,
            },
            writers,
        ))
    }
}

impl<'a> SdkProducerStages<'a> {
    pub fn verify(&self, native: &SqliteTaskStore) -> Result<SdkNamedProducerEvidence<'_>> {
        self.bound.verify(native)
    }

    /// Install only the original extents after the owned exchange exits.
    pub fn install(
        self,
        native: &SqliteTaskStore,
        sizes: &BTreeMap<String, u64>,
        cas: &LocalArtifacts,
        deadline: Instant,
    ) -> Result<SdkProducerResult<'a>> {
        self.verify(native)?;
        let bundle = local_named_attempt::install_origin_stages(
            self.stages,
            &self.bound.attempt.origin.contract,
            sizes,
            cas,
            deadline,
        )?;
        Ok(SdkProducerResult {
            bound: self.bound,
            bundle,
        })
    }
}

impl SdkProducerResult<'_> {
    pub(in crate::native_task) fn check(
        &self,
        tx: &Connection,
        completion: &Completion,
        contract: Option<&NamedReturnContract>,
        named: Option<&NamedReturnBundle>,
        replay: bool,
    ) -> Result<()> {
        let attempt = &self.bound.attempt;
        let origin = attempt.origin;
        if attempt.fence != completion.fence
            || completion.status != OutcomeStatus::Succeeded
            || contract != Some(&origin.contract)
            || named != Some(&self.bundle)
        {
            return Err(Rejection::Conflict.into());
        }
        let (phase, peer) = if replay {
            ((1, "accepted"), None)
        } else {
            submission::registered_slot(
                tx,
                &attempt.fence.deployment,
                &attempt.fence.worker_incarnation,
            )?;
            ((1, "claimed"), Some((0, "ready")))
        };
        if !matches_named_in_state(
            tx,
            &origin.producer,
            &origin.contract,
            &origin.consumer,
            &origin.input,
            &origin.canonical,
            phase,
            peer,
        )? {
            return Err(Rejection::Conflict.into());
        }
        Ok(())
    }
}

impl SqliteTaskStore {
    #[doc(hidden)]
    pub fn complete_sdk_named_producer(
        &mut self,
        result: &SdkProducerResult<'_>,
        cas: &LocalArtifacts,
        deadline: Instant,
    ) -> Result<Receipt> {
        let verified = NamedReturnStorage::default()
            .with_local(cas)
            .verify(
                &self.deployment.namespace,
                &result.bound.attempt.origin.contract,
                &result.bundle,
                MAX_OBJECT_BYTES,
                deadline,
            )
            .map_err(CommandError::Artifact)?;
        self.complete_sdk_producer_with(result, Evidence::Verified(verified))
    }

    #[doc(hidden)]
    pub fn replay_sdk_named_producer(&mut self, result: &SdkProducerResult<'_>) -> Result<Receipt> {
        self.complete_sdk_producer_with(result, Evidence::Replay(&result.bundle))
    }

    fn complete_sdk_producer_with(
        &mut self,
        result: &SdkProducerResult<'_>,
        evidence: Evidence<'_>,
    ) -> Result<Receipt> {
        let fence = result.bound.attempt.fence.clone();
        let completion = Completion {
            commit: format!("local:{}", fence.attempt),
            fence,
            status: result.bundle.status(),
            outcome: result.bundle.outcome_digest(),
        };
        self.complete_with(
            &completion,
            None,
            None,
            None,
            false,
            Some(evidence),
            Some(Authority::SdkProducer(result)),
        )
    }

    /// Take the first producer attempt through the ordinary native writer
    /// with named-origin checks. There is no worker launch or stage allocation.
    #[doc(hidden)]
    pub fn claim_sdk_named_producer<'a>(
        &mut self,
        expected: &Deployment,
        origin: &'a SdkNamedOrigin,
        worker: &str,
        lease_ms: u32,
    ) -> Result<Option<SdkNamedProducerAttempt<'a>>> {
        require_deployment(&self.deployment, expected)?;
        self.claim_inner(
            &origin.producer.id,
            worker,
            lease_ms,
            None,
            None,
            protected::ClaimRoute::LocalNamedOrigin(NamedProducerOrigin::Sdk(origin)),
        )
        .map(|admission| {
            admission.map(|admission| SdkNamedProducerAttempt {
                origin,
                fence: admission.fence,
            })
        })
    }

    /// Recheck the live fence and graph before handing evidence to a trusted
    /// caller. This does not renew the lease or attest the running worker.
    #[doc(hidden)]
    pub fn verify_sdk_named_producer<'a>(
        &self,
        attempt: &'a SdkNamedProducerAttempt<'_>,
    ) -> Result<SdkNamedProducerEvidence<'a>> {
        let lease_until_ms = self.verify_named_producer_fence(
            &attempt.fence,
            NamedProducerOrigin::Sdk(attempt.origin),
        )?;
        Ok(SdkNamedProducerEvidence {
            fence: &attempt.fence,
            lease_until_ms,
            origin_pin: &attempt.origin.canonical,
        })
    }

    /// Move the one original attempt into the pre-import handoff. Both
    /// success and refusal take ownership; inspection cannot recreate it.
    #[doc(hidden)]
    pub fn bind_sdk_named_producer<'a>(
        &self,
        attempt: SdkNamedProducerAttempt<'a>,
        prepared_origin: &SdkNamedOrigin,
    ) -> Result<BoundSdkNamedProducer<'a>> {
        if attempt.origin.canonical != prepared_origin.canonical {
            return Err(Rejection::Conflict.into());
        }
        self.verify_sdk_named_producer(&attempt)?;
        Ok(BoundSdkNamedProducer { attempt })
    }

    /// Verify just the pending metadata in one active deployment snapshot.
    #[doc(hidden)]
    pub fn verify_sdk_named_origin(
        &self,
        expected: &Deployment,
        origin: &SdkNamedOrigin,
    ) -> Result<bool> {
        require_deployment(&self.deployment, expected)?;
        let tx = self.conn.unchecked_transaction()?;
        require_active(&tx, expected)?;
        let matched = origin.matches_producer(&tx, (0, "ready"))?;
        tx.commit()?;
        Ok(matched)
    }
}
