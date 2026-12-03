//! Submission-only native projection of an authenticated SDK construction.

use super::*;
use crate::ConstructedNamedPlan;
use flow_model::{identity, profile::OperationalProfile};
use serde_json::json;

const FORMAT: &str = "rustflow/native-sdk-named-origin/v1";
const MANAGED_RETURN_DOMAIN: &[u8] = b"rustflow/native-sdk-named-managed-return/v1\0";

/// Exact pending pair. This type can only be derived from the workspace
/// reader's authenticated construction; it cannot be used to claim work.
pub struct SdkNamedOrigin {
    canonical: Vec<u8>,
    producer: Invocation,
    contract: NamedReturnContract,
    consumer: Invocation,
    input: LocalNamedInput,
}

impl SdkNamedOrigin {
    pub fn new(proof: &ConstructedNamedPlan, profile: &OperationalProfile) -> Result<Self> {
        let plan = proof.plan(profile).map_err(|_| Rejection::Invalid)?;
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
        let revision = blob_digest(&canonical);
        let owner = TaskOwner::new(
            &format!("definition:{revision}"),
            plan.producer.path,
            profile.limits,
        )
        .map_err(|_| Rejection::Invalid)?;
        let contract = NamedReturnContract::new(
            owner,
            plan.slots
                .into_iter()
                .map(|(name, codec)| (name.into(), codec))
                .collect(),
        )
        .map_err(|_| Rejection::Invalid)?;
        let producer = local_invocation(plan.producer.path, &revision, contract.digest());
        let input =
            LocalNamedInput::new(plan.parameter, &producer.id, &contract, plan.selected_slot)?;
        let mut result = MANAGED_RETURN_DOMAIN.to_vec();
        result.extend(
            identity::canonical(&evidence["consumer"]["codec"], profile.limits)
                .map_err(|_| Rejection::Invalid)?,
        );
        let mut consumer = local_invocation(plan.consumer.path, &revision, blob_digest(&result));
        consumer.inputs = input.digest();
        Ok(Self {
            canonical,
            producer,
            contract,
            consumer,
            input,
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
}

impl SqliteTaskStore {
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
        let matched = matches_named(
            &tx,
            &origin.producer,
            &origin.contract,
            &origin.consumer,
            &origin.input,
            &origin.canonical,
        )?;
        tx.commit()?;
        Ok(matched)
    }
}
