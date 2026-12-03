//! Test-only join to a real construction with its original compile inputs.

use flow_core::ordinary_named::lower_definition;
use flow_model::{
    Error, identity,
    profile::OperationalProfile,
    workflow::partitions::ports::{TaskOwner, TaskPort},
};
use flow_store::Store;
use serde_json::{Value, json};

pub(super) fn check(
    store: &Store<'_>,
    profile: &OperationalProfile,
    intent: &str,
    command: &Value,
) -> Result<Value, Error> {
    let retained = store
        .construction_outcome(intent, command)?
        .ok_or(Error("CONSTRUCTION_NOT_FOUND"))?;
    let plan = lower_definition(&retained["definition"], profile)?;
    let bindings = &retained["bindings"];
    let approval = bindings["approval_id"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    let scope = json!({
        "source_snapshot_ids":[bindings["source_id"]],
        "environment_id":bindings["environment_id"]
    });
    let inputs = store
        .compile_authorization(approval, &scope)?
        .prepare_inputs(&scope)?;
    let [source] = inputs.sources() else {
        return Err(Error("NAMED_PLAN_SOURCE_MISMATCH"));
    };
    let environment = inputs.environment();
    if source.record()["record_id"] != bindings["source_id"]
        || source.record()["payload"]["original_digest"] != identity::blob_digest(source.bytes())
        || retained["implementation_identity"] != plan.source_identity
        || environment["record_id"] != plan.environment_id
        || retained["implementation_descriptor"]["interpreter_identity"]
            != environment["payload"]["interpreter_identity"]
        || plan.module != "rustflow_captured"
    {
        return Err(Error("NAMED_PLAN_SOURCE_MISMATCH"));
    }
    // Use workspace Definition owners here. The native invocation owner does
    // not exist until a later builder assigns a checked executable revision.
    let producer = TaskOwner::new(plan.definition_id, plan.producer.path, profile.limits)?;
    let consumer = TaskOwner::new(plan.definition_id, plan.consumer.path, profile.limits)?;
    let selected = TaskPort::named_output(&producer, plan.selected_slot, profile.limits)?;
    let input = TaskPort::input(&consumer, plan.parameter, profile.limits)?;
    let cut = retained["committed_sequence"]
        .as_str()
        .and_then(|n| n.parse().ok())
        .ok_or(Error("CORRUPT_STORE"))?;
    let sibling = plan
        .slots
        .keys()
        .find(|&&name| name != plan.selected_slot)
        .ok_or(Error("UNSUPPORTED_NAMED_PLAN"))?;
    let sibling = TaskPort::named_output(&producer, sibling, profile.limits)?;
    if !matches!(
        store.read_constructed_named_consumer(intent, cut, &sibling, &input),
        Err(Error("PORT_CONSUMER_EDGE_MISMATCH"))
    ) {
        return Err(Error("UNEXPECTED_NAMED_SIBLING_SELECTION"));
    }
    // The import-free compatibility checker has no rule for the real SDK
    // builder environment. Exercise the active refusal using the exact edge;
    // do not fabricate an admission or weaken the environment to get a proof.
    let Err(error @ Error("PORT_EXECUTABLE_ENVIRONMENT_MISMATCH")) =
        store.read_constructed_named_consumer(intent, cut, &selected, &input)
    else {
        return Err(Error("UNEXPECTED_NAMED_CONSUMER_SELECTION"));
    };
    Ok(json!({
        "construction_id":intent,
        "construction_request_digest":retained["request_digest"],
        "construction_cut":cut,
        "definition_id":plan.definition_id,
        "source_snapshot_id":source.record()["record_id"],
        "source_digest":source.record()["payload"]["original_digest"],
        "implementation_identity":plan.source_identity,
        "environment_id":plan.environment_id,
        "abi":environment["payload"]["abi"],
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
