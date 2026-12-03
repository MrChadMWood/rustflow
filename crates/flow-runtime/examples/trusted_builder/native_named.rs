//! A non-dispatching projection of the authenticated SDK plan to native inputs.

use flow_model::{
    Error, identity,
    native_task::{Invocation, InvocationId, LossPolicy, Rejection, TaskCommands},
    ordinary_object::ObjectPlan,
    profile::OperationalProfile,
    result_bundle::NamedReturnContract,
    workflow::partitions::ports::TaskOwner,
};
use flow_store::{
    ConstructedNamedPlan,
    native_task::{CommandError, LocalNamedInput, NamedEdge, SqliteTaskStore, local_preview},
};
use serde_json::{Value, json};
use std::path::Path;

pub(crate) fn probe(
    proof: &ConstructedNamedPlan,
    profile: &OperationalProfile,
    database: &Path,
) -> Result<Value, Error> {
    let plan = proof.plan(profile)?;
    let construction = proof.construction();
    let environment = &proof.environment()["payload"];
    let source = proof.source().record();
    let edge = NamedEdge {
        producer: plan.producer.path,
        slot: plan.selected_slot,
        consumer: plan.consumer.path,
        parameter: plan.parameter,
    };
    let pin = json!({
        "workspace":proof.workspace(),
        "construction_id":construction["intent_id"],
        "request_digest":construction["request_digest"],
        "cut":proof.committed_sequence(),
        "definition_id":plan.definition_id,
        "implementation_identity": plan.source_identity,
        "loader":{
            "source_snapshot_id":source["record_id"],
            "source_digest":source["payload"]["original_digest"],
            "source_bytes":source["payload"]["byte_count"],
            "environment_id":plan.environment_id,
            "interpreter_identity":environment["interpreter_identity"],
            "interpreter_digest":environment["interpreter_digest"],
            "abi":environment["abi"],
            "sdk":proof.sdk_bundle()
        },
        "producer":{"module":plan.module,"qualname":plan.producer.qualname,"slots":plan.slots},
        "consumer":{"module":plan.module,"qualname":plan.consumer.qualname,"codec":plan.consumer_result},
        "edge":edge
    });
    // Fixture identity only. No retention, launch frame or permission adopts
    // this encoding as a native contract. Hash the roles and edge before
    // deriving the invocation-owned return contract or selected input.
    let mut preimage = b"rustflow/named-sdk-submission-probe/v1\0".to_vec();
    preimage.extend(identity::canonical(&pin, profile.limits)?);
    let revision = identity::blob_digest(&preimage);
    let owner = TaskOwner::new(
        &format!("definition:{revision}"),
        plan.producer.path,
        profile.limits,
    )?;
    let contract = NamedReturnContract::new(
        owner,
        plan.slots
            .into_iter()
            .map(|(name, codec)| (name.into(), codec))
            .collect(),
    )?;
    let invocation = |task: &str, inputs, output_contract| Invocation {
        id: InvocationId {
            run: local_preview::RUN.into(),
            revision: revision.clone(),
            task: task.into(),
        },
        definition: revision.clone(),
        inputs,
        output_contract,
        loss_policy: LossPolicy::Hold,
    };
    let producer = invocation(
        plan.producer.path,
        identity::blob_digest(b"rustflow/local-preview/bindings/v1\0{}"),
        contract.digest(),
    );
    let input = LocalNamedInput::new(plan.parameter, &producer.id, &contract, plan.selected_slot)
        .map_err(|_| Error("NAMED_NATIVE_INPUT_INVALID"))?;
    // Use the existing ordinary object descriptor map to represent the
    // requested single result in the probe. This does not authorize the
    // graph-wide ObjectPlan pin on a mixed named/ordinary submission.
    let result = ObjectPlan {
        outputs: [(plan.consumer.path.into(), plan.consumer_result)].into(),
    };
    let consumer = invocation(plan.consumer.path, input.digest(), result.digest());
    let mut store = SqliteTaskStore::initialize(database, local_preview::NAMESPACE)
        .map_err(|_| Error("NAMED_NATIVE_DATABASE"))?;
    // Exercise the real private writer. Never replace the consumer's result
    // with an inline scalar or submit one side to force a positive claim.
    for _ in 0..2 {
        if !matches!(
            store.submit_local_named_dependency(&producer, &contract, &consumer, &input),
            Err(CommandError::Rejected(Rejection::Invalid))
        ) {
            return Err(Error("UNEXPECTED_NAMED_NATIVE_SUBMISSION"));
        }
    }
    let worker = store
        .register_worker("named-sdk-probe")
        .map_err(|_| Error("NAMED_NATIVE_DATABASE"))?;
    for task in [&producer, &consumer] {
        if !matches!(store.claim(&task.id, &worker, 1_000), Ok(None)) {
            return Err(Error("UNEXPECTED_NAMED_NATIVE_CLAIM"));
        }
    }
    Ok(json!({
        "pin":pin,
        "producer_invocation":producer,
        "consumer_invocation":consumer,
        "named_output_contract":contract.digest(),
        "selected_input":input.digest(),
        "consumer_object_plan":result,
        "private_submission":"INVALID",
        "execution_authorized":false
    }))
}
