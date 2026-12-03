//! Read-only probe for the retained SDK construction and exact named edge.

use flow_model::{
    Error,
    profile::OperationalProfile,
    value::exact_fields,
    workflow::partitions::ports::{TaskOwner, TaskPort},
};
use flow_store::Snapshot;
use serde_json::{Value, json};
use std::path::Path;

pub(super) fn check(
    workspace: &Path,
    profile: &OperationalProfile,
    selector: &Value,
) -> Result<Value, Error> {
    exact_fields(
        selector.as_object().ok_or(Error("ARGUMENTS"))?,
        &[
            "construction_id",
            "request_digest",
            "cut",
            "definition_id",
            "producer",
            "slot",
            "consumer",
            "parameter",
        ],
    )?;
    let text = |field: &str| selector[field].as_str().ok_or(Error("ARGUMENTS"));
    let intent = text("construction_id")?;
    let cut = selector["cut"].as_i64().ok_or(Error("ARGUMENTS"))?;
    let definition = text("definition_id")?;
    let producer = TaskOwner::new(definition, text("producer")?, profile.limits)?;
    let consumer = TaskOwner::new(definition, text("consumer")?, profile.limits)?;
    let selected = TaskPort::named_output(&producer, text("slot")?, profile.limits)?;
    let input = TaskPort::input(&consumer, text("parameter")?, profile.limits)?;
    let snapshot = Snapshot::open(workspace, profile)?;
    let proof = snapshot.read_constructed_named_plan(
        intent,
        text("request_digest")?,
        cut,
        &selected,
        &input,
    )?;
    let plan = proof.plan(profile)?;
    // Ensure the existing import-free launch selection still refuses the
    // exact SDK graph at its portable environment gate.
    let Err(error @ Error("PORT_EXECUTABLE_ENVIRONMENT_MISMATCH")) =
        snapshot.read_constructed_named_consumer(intent, cut, &selected, &input)
    else {
        return Err(Error("UNEXPECTED_NAMED_CONSUMER_SELECTION"));
    };
    let retained = proof.construction();
    let source = proof.source().record();
    Ok(json!({
        "workspace":proof.workspace(),
        "construction_id":retained["intent_id"],
        "construction_request_digest":retained["request_digest"],
        "construction_cut":proof.committed_sequence(),
        "definition_id":plan.definition_id,
        "source_snapshot_id":source["record_id"],
        "source_digest":source["payload"]["original_digest"],
        "implementation_identity":plan.source_identity,
        "environment_id":proof.environment()["record_id"],
        "abi":proof.environment()["payload"]["abi"],
        "sdk_bundle":proof.sdk_bundle(),
        "module":plan.module,
        "producer_qualname":plan.producer.qualname,
        "consumer_qualname":plan.consumer.qualname,
        "selected_output":selected,
        "consumer_input":input,
        "slots":plan.slots,
        "consumer_result_codec":plan.consumer_result,
        "private_consumer_selection":error.0,
        "execution_authorized":false
    }))
}
