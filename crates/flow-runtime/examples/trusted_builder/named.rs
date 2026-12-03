//! Read-only probe for the retained SDK construction and exact named edge.

use flow_model::{
    Error,
    profile::OperationalProfile,
    value::exact_fields,
    workflow::partitions::ports::{TaskOwner, TaskPort},
};
use flow_runtime::{
    python_builder,
    sdk_bundle::{SdkPackage, send_descriptor},
};
use flow_store::{ConstructedNamedPlan, Snapshot};
use serde_json::{Value, json};
use std::{io::Write, os::unix::net::UnixStream, path::Path};

#[path = "native_named.rs"]
pub(super) mod native;

pub(super) fn read_plan<'p>(
    workspace: &Path,
    profile: &'p OperationalProfile,
    selector: &Value,
) -> Result<(Snapshot<'p>, ConstructedNamedPlan, (TaskPort, TaskPort)), Error> {
    let (selected, input) = ports(profile, selector)?;
    let snapshot = Snapshot::open(workspace, profile)?;
    let proof = snapshot.read_constructed_named_plan(
        selector["construction_id"]
            .as_str()
            .ok_or(Error("ARGUMENTS"))?,
        selector["request_digest"]
            .as_str()
            .ok_or(Error("ARGUMENTS"))?,
        selector["cut"].as_i64().ok_or(Error("ARGUMENTS"))?,
        &selected,
        &input,
    )?;
    Ok((snapshot, proof, (selected, input)))
}

fn ports(profile: &OperationalProfile, selector: &Value) -> Result<(TaskPort, TaskPort), Error> {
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
    let definition = text("definition_id")?;
    let producer = TaskOwner::new(definition, text("producer")?, profile.limits)?;
    let consumer = TaskOwner::new(definition, text("consumer")?, profile.limits)?;
    let selected = TaskPort::named_output(&producer, text("slot")?, profile.limits)?;
    let input = TaskPort::input(&consumer, text("parameter")?, profile.limits)?;
    Ok((selected, input))
}

pub(super) fn check(
    workspace: &Path,
    profile: &OperationalProfile,
    selector: &Value,
    interpreter: Option<&Path>,
) -> Result<Value, Error> {
    let (snapshot, proof, (selected, input)) = read_plan(workspace, profile, selector)?;
    let plan = proof.plan(profile)?;
    let retained = proof.construction();
    let intent = retained["intent_id"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    let cut = proof.committed_sequence();
    // Ensure the existing import-free launch selection still refuses the
    // exact SDK graph at its portable environment gate.
    let Err(error @ Error("PORT_EXECUTABLE_ENVIRONMENT_MISMATCH")) =
        snapshot.read_constructed_named_consumer(intent, cut, &selected, &input)
    else {
        return Err(Error("UNEXPECTED_NAMED_CONSUMER_SELECTION"));
    };
    drop(snapshot);
    if let Some(interpreter) = interpreter {
        send_loader_inputs(&proof, profile, interpreter)?;
    }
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

// Private fixture transport over a local socketpair. The checked input does
// not grant a worker launch or strengthen the existing import-free route.
fn send_loader_inputs(
    proof: &ConstructedNamedPlan,
    profile: &OperationalProfile,
    interpreter: &Path,
) -> Result<(), Error> {
    let source = std::str::from_utf8(proof.source().bytes())
        .map_err(|_| Error("INVALID_SOURCE_ENCODING"))?;
    let environment = python_builder::environment_for_source(interpreter, profile, source)?;
    let payload = &proof.environment()["payload"];
    for field in ["abi", "interpreter_identity", "interpreter_digest"] {
        if payload[field] != environment["payload"][field] {
            return Err(Error("NAMED_PLAN_INTERPRETER_MISMATCH"));
        }
    }
    let package = SdkPackage::shipped(profile)?;
    let mut sdk = package.description().clone();
    let pin = proof.sdk_bundle();
    if pin["digest"] != sdk["sha256"]
        || pin["size_bytes"]
            .as_str()
            .and_then(|size| size.parse::<usize>().ok())
            != Some(package.bytes().len())
    {
        return Err(Error("NAMED_PLAN_SDK_MISMATCH"));
    }
    let executable = interpreter
        .canonicalize()
        .map_err(|_| Error("INTERPRETER_IO"))?;
    let root = executable
        .ancestors()
        .nth(2)
        .ok_or(Error("INTERPRETER_LOCATION_MISMATCH"))?;
    // Same isolated search path as the reviewed runtime. The existing SDK
    // receiver checks it against the child before installing the bundle.
    sdk["python_paths"] = json!(
        [
            "lib/python313.zip",
            "lib/python3.13",
            "lib/python3.13/lib-dynload"
        ]
        .map(|path| root.join(path))
    );
    let plan = proof.plan(profile)?;
    let retained = proof.construction();
    let frame = json!({
        "sdk":sdk,
        "abi":payload["abi"],
        "interpreter_digest":payload["interpreter_digest"],
        "task":{
            "source_record":proof.source().record(),
            "source_utf8":source,
            "implementation_identity":plan.source_identity,
            "implementation_descriptor":retained["implementation_descriptor"]
        },
        "selectors":[
            {"module":plan.module,"qualname":plan.producer.qualname},
            {"module":plan.module,"qualname":plan.consumer.qualname}
        ],
        "slots":plan.slots.keys().collect::<Vec<_>>(),
        "parameter":plan.parameter,
        "selected_slot":plan.selected_slot
    });
    let frame = flow_model::identity::canonical(&frame, profile.limits)?;
    if frame.len() > 16_384 {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let file = package.sealed_file()?;
    let fd = rustix::io::dup(std::io::stdin()).map_err(|_| Error("SDK_HANDLE_IO"))?;
    let mut stream = UnixStream::from(fd);
    stream
        .write_all(&(frame.len() as u32).to_be_bytes())
        .and_then(|_| stream.write_all(&frame))
        .map_err(|_| Error("SDK_HANDLE_IO"))?;
    send_descriptor(&stream, &file).map_err(|_| Error("SDK_HANDLE_IO"))
}
