//! Private executable-origin fixtures on the ordinary native attempt boundary.
use super::{
    Entry, Graph, Plan, child,
    wire::{AttemptReply, WireValue, parse_reply},
};
use flow_model::{
    Error, Limits,
    native_task::Invocation,
    ordinary_object::{CodecId, MAX_OBJECT_BYTES, ObjectCodec},
    result_bundle::NamedReturnContract,
    workflow::partitions::ports::TaskOwner,
};
use flow_store::{
    ConstructedNamedConsumer, RegisteredPortOrigin,
    native_task::{
        ExecutableOriginPin, LocalExecutableAttempt, LocalNamedInput, NamedOriginSubmission,
        SqliteTaskStore, named_origin_revision, named_return_evidence::matches_invocation,
    },
};
use serde::Deserialize;
use std::{collections::BTreeMap, path::Path, time::Duration};

#[cfg(test)]
#[path = "port_origin/mapped.rs"]
mod mapped;

fn admitted_graph<'a>(plan: &'a Plan, origin: &RegisteredPortOrigin) -> Result<Graph<'a>, Error> {
    let ordinary = plan
        .digest()
        .map_err(|_| Error("PORT_EXECUTABLE_PLAN_INVALID"))?;
    let revision = flow_model::identity::blob_digest(
        format!(
            "rustflow/admitted-local-scalar/v1\0{ordinary}\0{}\0{}",
            origin.workspace(),
            origin.admission_digest()
        )
        .as_bytes(),
    );
    Graph::build(plan, revision).map_err(|_| Error("PORT_EXECUTABLE_PLAN_INVALID"))
}

fn build_pin(plan: &Plan, origin: &RegisteredPortOrigin) -> Result<ExecutableOriginPin, Error> {
    let graph = admitted_graph(plan, origin)?;
    let entry = entry_for(&graph, origin.port().owner().task_path())?;
    if graph.entries.len() != 1
        || plan.artifacts
        || plan.placement.is_some()
        || plan.repair_source.is_some()
        || entry.task.retry.is_some()
        || entry.task.deadline_at_ms.is_some()
        || entry.task.trigger_rule.is_some()
        || !entry.task.assets.is_empty()
        || !entry.task.after.is_empty()
        || !entry.task.inputs.is_empty()
    {
        return Err(Error("PORT_EXECUTABLE_PLAN_UNSUPPORTED"));
    }
    ExecutableOriginPin::validate_local_scalar(origin, entry.source, &entry.invocation)
}

const NAMED_DECLARATION: &str = "# rustflow-private-named-v1: ";
const NAMED_LIMITS: Limits = Limits {
    bytes: 1024,
    depth: 8,
    nodes: 64,
    integer_digits: 20,
};

#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct NamedDeclaration {
    pub(super) producer: String,
    pub(super) slots: BTreeMap<String, ObjectCodec>,
}

pub(super) use flow_store::native_task::NamedEdge as PlannedNamedEdge;

/// Builder output, not a native origin pin or a dispatch grant. The atomic
/// submission owner consumes this as a unit, including the exact source and
/// admitted origin, not as independently supplied invocations and digests.
pub(super) struct NamedOriginGraph<'a> {
    origin: &'a RegisteredPortOrigin,
    source: &'a str,
    producer: Invocation,
    contract: NamedReturnContract,
    consumer: Invocation,
    input: LocalNamedInput,
    selection: &'a ConstructedNamedConsumer,
}

impl NamedOriginGraph<'_> {
    pub(super) fn submission(&self) -> NamedOriginSubmission<'_> {
        (
            self.origin,
            self.source,
            &self.producer,
            &self.contract,
            &self.consumer,
            &self.input,
            self.selection,
        )
    }
}

pub(super) fn build_named_origin<'a>(
    plan: &'a Plan,
    origin: &'a RegisteredPortOrigin,
    selection: &'a ConstructedNamedConsumer,
    declaration: &NamedDeclaration,
    edge: &PlannedNamedEdge<'_>,
) -> Result<NamedOriginGraph<'a>, Error> {
    let task = origin.port().owner().task_path();
    if declaration.producer != task {
        return Err(Error("PORT_NAMED_OWNER_MISMATCH"));
    }
    origin.verify_source_and_callable(plan.source.as_bytes(), "rustflow_captured", task)?;
    if origin.portable_python().is_none() {
        return Err(Error("PORT_EXECUTABLE_ENVIRONMENT_UNSUPPORTED"));
    }
    // The fixture's private literal declaration is part of the captured
    // source. Decode it without importing/evaluating the source. The strict
    // bounded parser rejects duplicate keys before conversion to the map.
    let captured = plan
        .source
        .lines()
        .next()
        .and_then(|line| line.strip_prefix(NAMED_DECLARATION))
        .ok_or(Error("PORT_NAMED_DECLARATION_INVALID"))?;
    let captured: NamedDeclaration = flow_model::json::parse(captured.as_bytes(), NAMED_LIMITS)
        .ok()
        .and_then(|value| serde_json::from_value(value).ok())
        .ok_or(Error("PORT_NAMED_DECLARATION_INVALID"))?;
    if &captured != declaration {
        return Err(Error("PORT_NAMED_DECLARATION_MISMATCH"));
    }
    if captured.slots.len() != 2
        || !captured
            .slots
            .values()
            .all(|codec| codec.id == CodecId::Json && codec.is_valid())
        || captured
            .slots
            .values()
            .map(|codec| codec.max_bytes)
            .sum::<u64>()
            > MAX_OBJECT_BYTES
    {
        return Err(Error("PORT_NAMED_DECLARATION_INVALID"));
    }
    if !plan.tasks.iter().any(|entry| entry.name == edge.producer)
        || !plan.tasks.iter().any(|entry| entry.name == edge.consumer)
    {
        return Err(Error("PORT_NAMED_EDGE_OUTSIDE_SUBMISSION"));
    }
    if edge.producer != task {
        return Err(Error("PORT_NAMED_OWNER_MISMATCH"));
    }
    if !captured.slots.contains_key(edge.slot) {
        return Err(Error("PORT_NAMED_SLOT_MISMATCH"));
    }
    if plan.tasks.len() != 2
        || edge.producer == edge.consumer
        || plan.artifacts
        || plan.placement.is_some()
        || plan.repair_source.is_some()
        || plan.requested_asset.is_some()
        || plan.requested_assets.is_some()
        || plan.completed_empty
        || plan.empty_asset.is_some()
        || plan.tasks.iter().any(|entry| {
            entry.retry.is_some()
                || entry.deadline_at_ms.is_some()
                || entry.trigger_rule.is_some()
                || entry.output_codec.is_some()
                || !entry.assets.is_empty()
                || entry.subsettable
                || !entry.after.is_empty()
                || if entry.name == task {
                    !entry.inputs.is_empty()
                } else {
                    entry.inputs.len() != 1
                        || entry.inputs.get(edge.parameter).map(String::as_str) != Some(task)
                }
        })
    {
        return Err(Error("PORT_NAMED_PLAN_UNSUPPORTED"));
    }

    // Neither final TaskOwner/NamedReturnContract nor LocalNamedInput is
    // hashed here: each contains the resulting revision and would be circular.
    let revision = named_origin_revision(origin, &plan.source, selection, edge)?;
    let graph =
        Graph::build(plan, revision.clone()).map_err(|_| Error("PORT_EXECUTABLE_PLAN_INVALID"))?;
    let mut producer = entry_for(&graph, task)?.invocation.clone();
    let mut consumer = entry_for(&graph, edge.consumer)?.invocation.clone();
    let owner = TaskOwner::new(&format!("definition:{revision}"), task, NAMED_LIMITS)?;
    let contract = NamedReturnContract::new(owner, captured.slots.into_iter().collect())?;
    producer.output_contract = contract.digest();
    if !matches_invocation(&contract, &producer) {
        return Err(Error("PORT_EXECUTABLE_ENTRY_MISMATCH"));
    }
    let input = LocalNamedInput::new(edge.parameter, &producer.id, &contract, edge.slot)
        .map_err(|_| Error("PORT_NAMED_EDGE_INVALID"))?;
    consumer.inputs = input.digest();
    Ok(NamedOriginGraph {
        origin,
        source: plan.source.as_str(),
        producer,
        contract,
        consumer,
        input,
        selection,
    })
}

fn entry_for<'g, 'p>(graph: &'g Graph<'p>, path: &str) -> Result<&'g Entry<'p>, Error> {
    let entry = graph
        .by_name
        .get(path)
        .and_then(|&i| graph.entries.get(i))
        .ok_or(Error("PORT_EXECUTABLE_ENTRY_NOT_FOUND"))?;
    if entry.invocation.id.task != path || entry.task.name != path || !entry.invocation.is_valid() {
        return Err(Error("PORT_EXECUTABLE_ENTRY_MISMATCH"));
    }
    Ok(entry)
}

/// Build an execution frame only from a live native admission and the actual
/// builder entry. The worker must compare its own bytes and interpreter to
/// this projection; there is no check-only success or caller-supplied pin.
fn attempt_frame(
    store: &SqliteTaskStore,
    entry: &Entry<'_>,
    attempt: &LocalExecutableAttempt<'_>,
) -> Result<Vec<u8>, Error> {
    if entry.invocation != attempt.admission().invocation
        || entry.task.name != entry.invocation.id.task
    {
        return Err(Error("PORT_EXECUTABLE_ENTRY_MISMATCH"));
    }
    let admitted = store
        .verify_local_executable_attempt(attempt)
        .map_err(|_| Error("PORT_EXECUTABLE_ATTEMPT_REFUSED"))?;
    serde_json::to_vec(&serde_json::json!({
        "version": 1,
        "source": entry.source,
        "task": entry.task.name,
        "inputs": {},
        "admitted": admitted,
    }))
    .map_err(|_| Error("PORT_EXECUTABLE_PLAN_INVALID"))
}

/// Transport the exact frame from the trusted parent. A missing or
/// malformed reply leaves the native attempt unresolved (no failure receipt).
fn execute_attempt(
    store: &mut SqliteTaskStore,
    attempt: &LocalExecutableAttempt<'_>,
    python: &Path,
    entry: &Entry<'_>,
) -> Result<flow_model::native_task::Receipt, Error> {
    use flow_model::result_bundle::{ProposedOutcome, ResultBundle};
    let frame = attempt_frame(store, entry, attempt)?;
    let raw = child::admitted_fixture(python, &frame, || {
        store.verify_local_executable_attempt(attempt).is_ok()
    })
    .map_err(|_| Error("PORT_EXECUTABLE_WORKER_REFUSED"))?;
    let bundle = match parse_reply(&raw).map_err(|_| Error("PORT_EXECUTABLE_WORKER_REFUSED"))? {
        AttemptReply::Succeeded(WireValue::Scalar(value)) => Some(ResultBundle::new(
            super::NAMESPACE,
            ProposedOutcome::Succeeded {
                returned: Some(value.into_return()),
                outputs: vec![],
                checks: vec![],
            },
        )?),
        AttemptReply::Failed => None,
        _ => return Err(Error("PORT_EXECUTABLE_WORKER_REFUSED")),
    };
    store
        .complete_local_executable_attempt(attempt, bundle.as_ref())
        .map_err(|_| Error("PORT_EXECUTABLE_ACCEPTANCE_UNCONFIRMED"))
}

fn named_stage_frame(
    store: &SqliteTaskStore,
    attempt: &mut flow_store::native_task::LocalNamedOriginAttempt<'_>,
) -> Result<(serde_json::Value, Vec<std::os::fd::OwnedFd>), Error> {
    let stage = store
        .lend_local_named_origin_stages(attempt)
        .map_err(|_| Error("PORT_EXECUTABLE_ATTEMPT_REFUSED"))?;
    let mut outputs = serde_json::Map::new();
    for (index, ((name, codec), fd)) in stage
        .contract
        .slots()
        .iter()
        .zip(&stage.writers)
        .enumerate()
    {
        let info = rustix::fs::fstat(fd).map_err(|_| Error("PORT_NAMED_STAGE_INVALID"))?;
        outputs.insert(
            name.clone(),
            serde_json::json!({
                "handle": {"slot": index, "codec": codec},
                "identity": [info.st_dev.to_string(), info.st_ino.to_string()],
            }),
        );
    }
    Ok((
        serde_json::json!({
            "version": 1,
            "source": stage.source,
            "task": attempt.admission().invocation.id.task,
            "inputs": {},
            "admitted": stage.worker,
            "object_io": {"outputs": outputs},
        }),
        stage.writers,
    ))
}

fn named_consumer_frame(
    store: &SqliteTaskStore,
    attempt: &flow_store::native_task::LocalNamedOriginConsumer<'_>,
    cas: &flow_store::native_artifacts::LocalArtifacts,
    deadline: std::time::Instant,
) -> Result<(serde_json::Value, std::os::fd::OwnedFd), Error> {
    use super::object_io::{InputResolver, StagedObject};
    let verify = || {
        store
            .verify_local_named_origin_consumer(attempt)
            .map_err(|_| Error("PORT_EXECUTABLE_ATTEMPT_REFUSED"))
    };
    verify()?;
    let (parameter, slot, receipt, codec, reference) = attempt.argument();
    let stage = StagedObject::input(
        InputResolver::Local(cas),
        reference,
        codec.max_bytes,
        deadline,
    )?;
    let reader = stage
        .reader()
        .map_err(|_| Error("PORT_NAMED_STAGE_INVALID"))?;
    let (source, worker) = verify()?;
    Ok((
        serde_json::json!({
            "version": 1,
            "source": source,
            "task": attempt.admission().invocation.id.task,
            "inputs": {},
            "admitted": worker,
            "object_io": {"named_input": {
                "producer": receipt.completion.fence.invocation.task,
                "slot": slot,
                "parameter": parameter,
                "digest": reference.blob_digest(),
                "handle": {"slot": 0, "codec": codec, "size": reference.byte_count()},
            }},
        }),
        reader,
    ))
}

fn named_consumer_result(reply: &[u8]) -> Result<flow_model::result_bundle::ResultBundle, Error> {
    use flow_model::result_bundle::{ProposedOutcome, ResultBundle};
    let refused = Error("PORT_NAMED_CONSUMER_REPLY_REFUSED");
    let AttemptReply::Succeeded(WireValue::Scalar(value)) =
        parse_reply(reply).map_err(|_| refused)?
    else {
        return Err(refused);
    };
    ResultBundle::new(
        super::NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: Some(value.into_return()),
            outputs: vec![],
            checks: vec![],
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use flow_model::{
        identity::blob_digest,
        native_task::{Rejection, TaskCommands},
    };
    use flow_store::native_task::CommandError;
    use std::path::PathBuf;

    fn origin_fixture(variable: &str) -> (PathBuf, String, RegisteredPortOrigin) {
        let root = PathBuf::from(std::env::var_os(variable).unwrap());
        let profile = flow_model::profile::parse(
            include_bytes!("../../../../../profiles/candidates/builder-linux-dx008.json"),
            true,
        )
        .unwrap();
        let fixture: serde_json::Value =
            serde_json::from_slice(&std::fs::read(root.join("port-origin-test.json")).unwrap())
                .unwrap();
        let origin = flow_store::Snapshot::open(&root, &profile)
            .unwrap()
            .read_admitted_port_origin(
                fixture["command"].as_str().unwrap(),
                fixture["binding"].as_str().unwrap(),
            )
            .unwrap();
        (root, fixture["source"].as_str().unwrap().to_owned(), origin)
    }

    fn fixture() -> (PathBuf, PathBuf, String, RegisteredPortOrigin) {
        let (root, source, origin) = origin_fixture("RF_PORT_ORIGIN_FIXTURE");
        let python = PathBuf::from(std::env::var_os("RF_PORT_ORIGIN_PYTHON").unwrap());
        (root, python, source, origin)
    }

    fn named_fixture() -> (
        PathBuf,
        String,
        RegisteredPortOrigin,
        ConstructedNamedConsumer,
    ) {
        use flow_model::workflow::partitions::ports::TaskPort;
        let (root, source, origin) = origin_fixture("RF_NAMED_ORIGIN_FIXTURE");
        let profile = flow_model::profile::parse(
            include_bytes!("../../../../../profiles/candidates/builder-linux-dx008.json"),
            true,
        )
        .unwrap();
        let fixture: serde_json::Value =
            serde_json::from_slice(&std::fs::read(root.join("port-origin-test.json")).unwrap())
                .unwrap();
        let owner = origin.port().owner();
        let down = TaskOwner::new(owner.definition_id(), "down", NAMED_LIMITS).unwrap();
        let right = TaskPort::named_output(owner, "right", NAMED_LIMITS).unwrap();
        let payload = TaskPort::input(&down, "payload", NAMED_LIMITS).unwrap();
        let selection = flow_store::Snapshot::open(&root, &profile)
            .unwrap()
            .read_constructed_named_consumer(
                fixture["construction"].as_str().unwrap(),
                origin.registry_sequence(),
                &right,
                &payload,
            )
            .unwrap();
        (root, source, origin, selection)
    }

    fn plan(source: &str) -> Plan {
        Plan::read(
            serde_json::json!({"version":1,"source":source,"tasks":[{"name":"up","inputs":{}}]})
                .to_string()
                .as_bytes(),
        )
        .unwrap()
    }

    #[test]
    #[ignore = "requires a real exported named workspace and isolated CPython 3.13/3.11 with checkout SDK"]
    fn admitted_named_origin_child_runs_exact_constructed_consumer() {
        let (root, source, origin, selection) = named_fixture();
        let python = PathBuf::from(std::env::var_os("RF_PORT_ORIGIN_PYTHON").unwrap());
        let wrong_python = PathBuf::from(std::env::var_os("RF_PORT_ORIGIN_WRONG_PYTHON").unwrap());
        let plan = Plan::read(
            serde_json::json!({"version":1,"source":source,"tasks":[
                {"name":"up","inputs":{}},{"name":"down","inputs":{"payload":"up"}}
            ]})
            .to_string()
            .as_bytes(),
        )
        .unwrap();
        let codec = |max_bytes| ObjectCodec {
            id: CodecId::Json,
            version: 1,
            max_bytes,
            module: None,
        };
        let built = build_named_origin(
            &plan,
            &origin,
            &selection,
            &NamedDeclaration {
                producer: "up".into(),
                slots: BTreeMap::from([("left".into(), codec(16)), ("right".into(), codec(32))]),
            },
            &PlannedNamedEdge {
                producer: "up",
                slot: "right",
                consumer: "down",
                parameter: "payload",
            },
        )
        .unwrap();
        for case in [
            "positive",
            "source",
            "callable",
            "interpreter",
            "swap",
            "same-extent",
            "missing",
            "wrong-slot",
            "codec",
            "ordinary",
            "consumer-source",
            "consumer-callable",
            "consumer-interpreter",
            "consumer-slot",
            "consumer-parameter",
            "consumer-digest",
            "consumer-same-size-input",
            "consumer-missing-input",
            "consumer-ordinary",
        ] {
            let db = root
                .parent()
                .unwrap()
                .join(format!("named-stage-{case}.sqlite"));
            let mut store = SqliteTaskStore::initialize(&db, super::super::NAMESPACE).unwrap();
            let deployment = store.deployment().clone();
            store
                .submit_local_named_origin(&deployment, built.submission())
                .unwrap();
            let worker = store.register_worker("named-stage-fixture").unwrap();
            let mut attempt = store
                .claim_local_named_origin(&deployment, built.submission(), &worker, 30_000)
                .unwrap()
                .unwrap();
            let (mut frame, mut fds) = named_stage_frame(&store, &mut attempt).unwrap();
            assert!(
                named_stage_frame(&store, &mut attempt).is_err(),
                "stages cannot be lent twice"
            );
            let mut actual_python = &python;
            match case {
                "source" => frame["source"] = format!("{source}\n").into(),
                "callable" => frame["admitted"]["qualname"] = "down".into(),
                "interpreter" => actual_python = &wrong_python,
                "swap" => fds.swap(0, 1),
                "same-extent" => {
                    use rustix::fs::{self, MemfdFlags, SealFlags};
                    let replacement = std::fs::File::from(
                        fs::memfd_create(
                            "different-stage",
                            MemfdFlags::CLOEXEC | MemfdFlags::ALLOW_SEALING,
                        )
                        .unwrap(),
                    );
                    replacement.set_len(32).unwrap();
                    fs::fcntl_add_seals(&replacement, SealFlags::GROW | SealFlags::SHRINK).unwrap();
                    fds[1] = replacement.into();
                }
                "missing" => {
                    fds.pop();
                }
                "wrong-slot" => {
                    frame["object_io"]["outputs"]["right"]["handle"]["slot"] = 0.into();
                }
                "codec" => {
                    frame["object_io"]["outputs"]["right"]["handle"]["codec"]["max_bytes"] =
                        31.into()
                }
                _ => (),
            }
            let frame = serde_json::to_vec(&frame).unwrap();
            let live = || store.verify_local_named_origin_attempt(&attempt).is_ok();
            let reply = if case == "ordinary" {
                child::exchange(
                    child::Launch::Direct(actual_python),
                    "flow_sdk._local_worker",
                    &frame,
                    fds,
                    live,
                    Some(Duration::from_secs(5)),
                )
            } else {
                child::admitted_fixture_exchange(actual_python, &frame, fds, live)
            };
            let mut left = [0; 5];
            let mut right = [0; 2];
            attempt.read_stage_prefix("left", &mut left).unwrap();
            attempt.read_stage_prefix("right", &mut right).unwrap();
            let commit = format!("local:{}", attempt.admission().fence.attempt);
            assert!(store.lookup(&commit).unwrap().is_none());
            if case == "positive" || case.starts_with("consumer-") {
                use flow_store::native_artifacts::LocalArtifacts;
                use std::os::unix::fs::DirBuilderExt;
                let reply = reply.unwrap();
                let response: serde_json::Value = serde_json::from_slice(&reply).unwrap();
                assert_eq!(
                    response,
                    serde_json::json!({"version":1,"status":"object","size":{"left":5,"right":2}})
                );
                assert_eq!(&left, b"false");
                assert_eq!(&right, b"20");
                let cas_root = root
                    .parent()
                    .unwrap()
                    .join(format!("named-origin-cas-{case}"));
                std::fs::DirBuilder::new()
                    .mode(0o700)
                    .create(&cas_root)
                    .unwrap();
                let cas = LocalArtifacts::initialize(&cas_root, super::super::NAMESPACE).unwrap();
                let deadline = std::time::Instant::now() + Duration::from_secs(10);
                let receipt = store
                    .complete_local_named_origin_staged(&mut attempt, &reply, &cas, deadline)
                    .unwrap();
                assert_eq!(receipt.completion.commit, commit);
                let (retained, bundle) = store.lookup_named_bundle(&commit).unwrap().unwrap();
                assert_eq!(retained, receipt);
                for (slot, bytes) in [("left", b"false".as_slice()), ("right", b"20")] {
                    assert_eq!(
                        cas.read_verified(&bundle.proposal().slots()[slot], 32, deadline)
                            .unwrap(),
                        bytes,
                    );
                }
                assert!(store.materializations(&commit).unwrap().is_empty());
                assert!(store.ready(None, 10).unwrap().ready.is_empty());
                let mut consumer = store
                    .claim_local_named_origin_consumer(
                        &deployment,
                        built.submission(),
                        &receipt,
                        &worker,
                        30_000,
                    )
                    .unwrap()
                    .unwrap();
                let (parameter, slot, original, codec, reference) = consumer.argument();
                assert_eq!((parameter, slot, original), ("payload", "right", &receipt));
                assert_eq!(codec, &built.contract.slots()["right"]);
                assert_eq!(reference, &bundle.proposal().slots()["right"]);
                let bytes = store
                    .read_local_named_origin_argument(&consumer, &cas, deadline)
                    .unwrap();
                assert_eq!(bytes, b"20");
                let (mut frame, fd) =
                    named_consumer_frame(&store, &consumer, &cas, deadline).unwrap();
                assert_eq!(frame["admitted"]["qualname"], "down");
                assert_eq!(frame["admitted"]["python"], serde_json::json!([3, 13]));
                assert_eq!(frame["task"], "down");
                let mut fds = vec![fd];
                let mut actual_python = &python;
                let input = &mut frame["object_io"]["named_input"];
                match case {
                    "consumer-source" => frame["source"] = format!("{source}\n").into(),
                    "consumer-callable" => frame["admitted"]["qualname"] = "up".into(),
                    "consumer-interpreter" => actual_python = &wrong_python,
                    "consumer-slot" => input["slot"] = "left".into(),
                    "consumer-parameter" => input["parameter"] = "other".into(),
                    "consumer-digest" => input["digest"] = blob_digest(b"21").into(),
                    "consumer-missing-input" => fds.clear(),
                    "consumer-same-size-input" => {
                        use super::super::object_io::{InputResolver, StagedObject};
                        let wrong = cas.install(b"21".as_slice(), 2, deadline).unwrap();
                        let stage =
                            StagedObject::input(InputResolver::Local(&cas), &wrong, 32, deadline)
                                .unwrap();
                        fds[0] = stage.reader().unwrap();
                    }
                    _ => (),
                }
                let frame = serde_json::to_vec(&frame).unwrap();
                store
                    .begin_local_named_origin_consumer_exchange(&mut consumer)
                    .unwrap();
                let live = || store.verify_local_named_origin_consumer(&consumer).is_ok();
                let reply = if case == "consumer-ordinary" {
                    child::exchange(
                        child::Launch::Direct(actual_python),
                        "flow_sdk._local_worker",
                        &frame,
                        fds,
                        live,
                        Some(Duration::from_secs(5)),
                    )
                } else {
                    child::admitted_fixture_exchange(actual_python, &frame, fds, live)
                };
                let consumer_commit = format!("local:{}", consumer.admission().fence.attempt);
                assert!(store.lookup(&consumer_commit).unwrap().is_none());
                assert!(
                    store
                        .begin_local_named_origin_consumer_exchange(&mut consumer)
                        .is_err()
                );
                assert!(store.replay_local_named_origin_consumer(&consumer).is_err());
                let consumer_receipt = if case == "positive" {
                    let bundle = named_consumer_result(&reply.unwrap()).unwrap();
                    assert_eq!(
                        super::super::Scalar::from_bundle(&bundle).unwrap(),
                        super::super::Scalar::Integer(42)
                    );
                    Some(
                        store
                            .complete_local_named_origin_consumer(&mut consumer, bundle)
                            .unwrap(),
                    )
                } else {
                    assert!(
                        reply.is_err(),
                        "pre-body consumer refusal sent a reply: {case}"
                    );
                    None
                };
                assert!(
                    store
                        .claim_local_named_origin_consumer(
                            &deployment,
                            built.submission(),
                            &receipt,
                            &worker,
                            30_000,
                        )
                        .unwrap()
                        .is_none()
                );
                let Some(consumer_receipt) = consumer_receipt else {
                    assert!(store.lookup(&consumer_commit).unwrap().is_none());
                    continue;
                };
                assert_eq!(
                    consumer_receipt.completion.fence,
                    consumer.admission().fence
                );
                drop(store);
                drop(cas);
                std::fs::remove_dir_all(&cas_root).unwrap();
                let digest = origin.source_digest().strip_prefix("sha256:").unwrap();
                let path = root.join(format!("source-{digest}.utf8"));
                let offline = path.with_extension("offline");
                std::fs::rename(&path, &offline).unwrap();
                let result = (|| {
                    let reader = SqliteTaskStore::open_read_only(&db)?;
                    let mut writer = SqliteTaskStore::open(&db)?;
                    Ok::<_, CommandError>((
                        reader.lookup(&consumer_commit)?,
                        reader.lookup_bundle(&consumer_commit)?,
                        reader.materializations(&consumer_commit)?,
                        writer.replay_local_named_origin_consumer(&consumer)?,
                        writer.replay_local_named_origin(&attempt)?,
                    ))
                })();
                std::fs::rename(offline, path).unwrap(); // keep the other fixture cases reusable
                let (retained, bundle, materializations, replayed_consumer, replayed_producer) =
                    result.unwrap();
                assert_eq!(retained.as_ref(), Some(&consumer_receipt));
                assert_eq!(
                    super::super::Scalar::from_bundle(&bundle.unwrap()).unwrap(),
                    super::super::Scalar::Integer(42)
                );
                assert!(materializations.is_empty());
                assert_eq!(replayed_consumer, consumer_receipt);
                assert_eq!(replayed_producer, receipt);
            } else {
                assert!(
                    reply.is_err(),
                    "pre-body refusal must not send a task reply: {case}"
                );
                assert_eq!(left, [0; 5], "{case}");
                assert_eq!(right, [0; 2], "{case}");
            }
        }
    }

    #[test]
    fn named_consumer_completion_requires_a_successful_inline_scalar_reply() {
        for reply in [
            br#"{"version":1,"status":"failed"}"#.as_slice(),
            br#"{"version":1,"status":"succeeded"}"#,
            br#"{"version":1,"status":"succeeded","value":42,"value":43}"#,
            br#"{"version":1,"status":"object","size":2}"#,
            br#"{"version":1,"status":"succeeded","value":{"bytes_hex":"3230"}}"#,
        ] {
            assert!(named_consumer_result(reply).is_err());
        }
    }

    #[test]
    #[ignore = "requires the isolated admitted workspace exported by the named builder fixture"]
    fn admitted_named_builder_binds_exact_invocations_before_contract_and_input() {
        let (root, source, origin, selection) = named_fixture();
        let author_plan = |source: &str| {
            Plan::read(
                serde_json::json!({"version":1,"source":source,"tasks":[
                    {"name":"up","inputs":{}},{"name":"down","inputs":{"payload":"up"}}
                ]})
                .to_string()
                .as_bytes(),
            )
            .unwrap()
        };
        let plan = author_plan(&source);
        let json = |max_bytes| ObjectCodec {
            id: CodecId::Json,
            version: 1,
            max_bytes,
            module: None,
        };
        let mut declaration = NamedDeclaration {
            producer: "up".into(),
            slots: BTreeMap::from([("left".into(), json(16)), ("right".into(), json(32))]),
        };
        let edge = PlannedNamedEdge {
            producer: "up",
            slot: "right",
            consumer: "down",
            parameter: "payload",
        };
        let built = build_named_origin(&plan, &origin, &selection, &declaration, &edge).unwrap();
        let (registered, checked_source, producer, contract, consumer, input, constructed) =
            built.submission();
        assert_eq!(registered, &origin);
        assert!(std::ptr::eq(constructed, &selection));
        assert_eq!(checked_source.as_bytes(), source.as_bytes());
        assert!(matches_invocation(contract, producer));
        assert_eq!(input.producer(), &producer.id);
        assert_eq!(consumer.inputs, input.digest());
        assert_eq!(built.producer.id.task, "up");
        assert_eq!(built.consumer.id.task, "down");
        assert_eq!(built.producer.id.revision, built.consumer.id.revision);
        assert_eq!(built.producer.definition, built.producer.id.revision);
        assert_eq!(built.consumer.definition, built.producer.definition);
        assert_ne!(built.producer.definition, plan.digest().unwrap());
        assert_eq!(
            built.contract.task().definition_id(),
            format!("definition:{}", built.producer.definition)
        );
        assert_ne!(built.contract.task(), origin.port().owner());
        assert_eq!(origin.port().name(), "other"); // workspace asset output, not a return slot
        assert_eq!(built.contract.slots(), &declaration.slots);
        assert_eq!(built.producer.output_contract, built.contract.digest());
        assert_eq!(built.input.producer(), &built.producer.id);
        assert_eq!(built.input.parameter(), "payload");
        assert_eq!(built.input.slot(), "right");
        assert_eq!(built.consumer.inputs, built.input.digest());
        assert_eq!(
            built.consumer.output_contract,
            super::super::output_contract()
        );
        // The exact graph has a real down entry, but sharing the captured
        // source and plan revision does not project the producer's authority
        // onto that entry.
        let graph = Graph::build(&plan, built.consumer.definition.clone()).unwrap();
        let down = entry_for(&graph, "down").unwrap();
        assert_eq!(down.invocation.id, built.consumer.id);
        assert_eq!(
            origin.verify_source_and_callable(
                down.source.as_bytes(),
                "rustflow_captured",
                &down.task.name,
            ),
            Err(Error("PORT_EXECUTABLE_CALLABLE_MISMATCH"))
        );

        let rebuilt = build_named_origin(&plan, &origin, &selection, &declaration, &edge).unwrap();
        assert_eq!(built.producer, rebuilt.producer);
        assert_eq!(built.consumer, rebuilt.consumer);
        assert_eq!(
            built.contract.canonical_bytes(),
            rebuilt.contract.canonical_bytes()
        );
        assert_eq!(built.input.digest(), rebuilt.input.digest());

        // An actual checked Graph tuple, not separately assembled store IDs.
        let db = root.parent().unwrap().join("named-origin-builder.sqlite");
        let mut store = SqliteTaskStore::initialize(&db, super::super::NAMESPACE).unwrap();
        let deployment = store.deployment().clone();
        assert!(
            !store
                .verify_local_named_origin(&deployment, built.submission())
                .unwrap()
        );
        store
            .submit_local_named_origin(&deployment, built.submission())
            .unwrap();
        store
            .submit_local_named_origin(&deployment, rebuilt.submission())
            .unwrap();
        assert!(
            SqliteTaskStore::open_read_only(&db)
                .unwrap()
                .verify_local_named_origin(&deployment, rebuilt.submission())
                .unwrap()
        );
        // Real builder tuple to the first native producer fence, with only
        // a synthetic worker registration. Nothing is staged or launched.
        let worker = store.register_worker("named-origin-builder").unwrap();
        let attempt = store
            .claim_local_named_origin(&deployment, rebuilt.submission(), &worker, 30_000)
            .unwrap()
            .unwrap();
        assert_eq!(attempt.admission().invocation, rebuilt.producer);
        assert_eq!(attempt.admission().fence.worker_incarnation, worker);
        assert_eq!(attempt.admission().fence.epoch, 1);
        SqliteTaskStore::open_read_only(&db)
            .unwrap()
            .verify_local_named_origin_attempt(&attempt)
            .unwrap();

        assert!(matches!(
            build_named_origin(
                &plan,
                &origin,
                &selection,
                &declaration,
                &PlannedNamedEdge {
                    slot: "left",
                    ..edge
                },
            ),
            Err(Error("PORT_CONSUMER_EDGE_MISMATCH"))
        ));
        for slot in ["other", "missing", "result"] {
            assert!(matches!(
                build_named_origin(
                    &plan,
                    &origin,
                    &selection,
                    &declaration,
                    &PlannedNamedEdge { slot, ..edge }
                ),
                Err(Error("PORT_NAMED_SLOT_MISMATCH"))
            ));
        }
        assert!(matches!(
            build_named_origin(
                &plan,
                &origin,
                &selection,
                &declaration,
                &PlannedNamedEdge {
                    consumer: "elsewhere",
                    ..edge
                }
            ),
            Err(Error("PORT_NAMED_EDGE_OUTSIDE_SUBMISSION"))
        ));
        assert!(matches!(
            build_named_origin(
                &plan,
                &origin,
                &selection,
                &declaration,
                &PlannedNamedEdge {
                    producer: "down",
                    ..edge
                }
            ),
            Err(Error("PORT_NAMED_OWNER_MISMATCH"))
        ));
        assert!(matches!(
            build_named_origin(
                &plan,
                &origin,
                &selection,
                &declaration,
                &PlannedNamedEdge {
                    parameter: "other",
                    ..edge
                }
            ),
            Err(Error("PORT_NAMED_PLAN_UNSUPPORTED"))
        ));
        declaration.slots.insert("right".into(), json(31));
        assert!(matches!(
            build_named_origin(&plan, &origin, &selection, &declaration, &edge),
            Err(Error("PORT_NAMED_DECLARATION_MISMATCH"))
        ));
        assert!(matches!(
            build_named_origin(
                &author_plan(&source.replace("\"max_bytes\":32", "\"max_bytes\":31")),
                &origin,
                &selection,
                &declaration,
                &edge
            ),
            Err(Error("PORT_EXECUTABLE_SOURCE_MISMATCH"))
        ));
        assert!(matches!(
            build_pin(&plan, &origin),
            Err(Error("PORT_EXECUTABLE_PLAN_UNSUPPORTED"))
        ));
        assert_eq!(
            ExecutableOriginPin::validate_local_scalar(&origin, &source, &built.producer)
                .unwrap_err(),
            Error("PORT_EXECUTABLE_ENTRY_MISMATCH")
        );
    }

    #[test]
    #[ignore = "requires isolated real workspace fixture and CPython 3.13 with the checkout SDK"]
    fn native_attempt_rechecks_the_real_worker_and_accepts_only_the_exact_scalar() {
        let (root, python, source, origin) = fixture();
        let plan = plan(&source);
        let graph = admitted_graph(&plan, &origin).unwrap();
        let entry = entry_for(&graph, "up").unwrap();
        let pin = build_pin(&plan, &origin).unwrap();
        let db = root.parent().unwrap().join("worker-pin.sqlite");
        let claim = |db: &Path| {
            let mut store = SqliteTaskStore::initialize(db, super::super::NAMESPACE).unwrap();
            let deployment = store.deployment().clone();
            let worker = store.register_worker("worker-pin-fixture").unwrap();
            store
                .submit_local_executable_origin(&deployment, &pin)
                .unwrap();
            let attempt = store
                .claim_local_executable_origin(&deployment, &pin, &worker, 30_000)
                .unwrap()
                .unwrap();
            (store, attempt)
        };
        let (mut store, attempt) = claim(&db);
        let frame = attempt_frame(&store, entry, &attempt).unwrap();
        let wire: serde_json::Value = serde_json::from_slice(&frame).unwrap();
        let canonical: serde_json::Value = serde_json::from_slice(pin.canonical_bytes()).unwrap();
        assert_eq!(
            wire["source"].as_str().unwrap().as_bytes(),
            source.as_bytes()
        );
        assert_eq!(wire["task"], canonical[1]["invocation"]["id"]["task"]);
        assert_eq!(wire["inputs"], serde_json::json!({}));
        assert_eq!(
            wire["admitted"],
            serde_json::json!({
                "source_digest": canonical[1]["source"],
                "module": canonical[1]["callable"][0],
                "qualname": canonical[1]["callable"][1],
                "python": canonical[1]["portable_python"],
            })
        );
        let ordinary = Graph::new(&plan).unwrap();
        assert!(matches!(
            attempt_frame(&store, entry_for(&ordinary, "up").unwrap(), &attempt),
            Err(Error("PORT_EXECUTABLE_ENTRY_MISMATCH"))
        ));
        // A refused exchange never establishes non-start. Each negative
        // process control has its own attempt and is never dispatched again.
        let reject = |label: &str,
                      python: &Path,
                      admitted: bool,
                      change: &dyn Fn(&mut serde_json::Value)| {
            let separate = root
                .parent()
                .unwrap()
                .join(format!("refused-{label}.sqlite"));
            let (store, attempt) = claim(&separate);
            let frame = attempt_frame(&store, entry, &attempt).unwrap();
            let mut wire = serde_json::from_slice(&frame).unwrap();
            change(&mut wire);
            let bytes = serde_json::to_vec(&wire).unwrap();
            let live = || store.verify_local_executable_attempt(&attempt).is_ok();
            let result = if admitted {
                child::admitted_fixture(python, &bytes, live)
            } else {
                child::exchange(
                    child::Launch::Direct(python),
                    "flow_sdk._local_worker",
                    &bytes,
                    Vec::new(),
                    live,
                    Some(Duration::from_secs(5)),
                )
            };
            assert!(result.is_err(), "accepted refused control {label}");
            let commit = format!("local:{}", attempt.admission().fence.attempt);
            assert!(store.lookup(&commit).unwrap().is_none());
        };
        reject("ordinary", &python, false, &|_| {});
        // Tamper after the trusted parent created the frame: the actual child
        // must refuse even when the changed source still returns the same value.
        reject("source", &python, true, &|wire| {
            wire["source"] = format!("{source}\n").into()
        });
        for (key, value) in [
            ("module", serde_json::json!("_flow_local_source")),
            ("qualname", serde_json::json!("down")),
            ("python", serde_json::json!([3, 14])),
        ] {
            reject(key, &python, true, &|wire| {
                wire["admitted"][key] = value.clone()
            });
        }
        reject("unpinned", &python, true, &|wire| {
            let metadata = wire["admitted"].as_object_mut().unwrap();
            metadata.remove("source_digest");
            metadata.insert("check_only".into(), false.into());
        });
        let wrong_python = PathBuf::from(std::env::var_os("RF_PORT_ORIGIN_WRONG_PYTHON").unwrap());
        reject("interpreter", &wrong_python, true, &|_| {});
        let commit = format!("local:{}", attempt.admission().fence.attempt);
        assert!(store.lookup(&commit).unwrap().is_none());
        let receipt = execute_attempt(&mut store, &attempt, &python, entry).unwrap();
        assert!(matches!(
            attempt_frame(&store, entry, &attempt),
            Err(Error("PORT_EXECUTABLE_ATTEMPT_REFUSED"))
        ));
        drop(store);
        let reader = SqliteTaskStore::open_read_only(&db).unwrap();
        assert_eq!(reader.lookup(&commit).unwrap(), Some(receipt));
        let bundle = reader.lookup_bundle(&commit).unwrap().unwrap();
        assert_eq!(
            super::super::Scalar::from_bundle(&bundle).unwrap(),
            super::super::Scalar::Integer(20)
        );
    }

    #[test]
    #[ignore = "requires isolated real workspace fixture and CPython 3.13 with the checkout SDK"]
    fn graph_origin_pin_reopens_before_body_and_never_claims() {
        let (root, _, source, origin) = fixture();
        assert!(matches!(
            build_pin(&plan("def up(): return 21\n"), &origin),
            Err(Error("PORT_EXECUTABLE_SOURCE_MISMATCH"))
        ));
        let plan = plan(&source);
        let pin = build_pin(&plan, &origin).unwrap();
        let ordinary = Graph::new(&plan).unwrap();
        assert_eq!(
            ExecutableOriginPin::validate_local_scalar(
                &origin,
                &source,
                &entry_for(&ordinary, "up").unwrap().invocation
            )
            .unwrap_err(),
            Error("PORT_EXECUTABLE_ENTRY_MISMATCH")
        );
        let db = root.parent().unwrap().join("builder-pin.sqlite");
        let mut store = SqliteTaskStore::initialize(&db, super::super::NAMESPACE).unwrap();
        let deployment = store.deployment().clone();
        assert!(
            !store
                .verify_local_executable_origin(&deployment, &pin)
                .unwrap()
        );
        store
            .submit_local_executable_origin(&deployment, &pin)
            .unwrap();
        store
            .submit_local_executable_origin(&deployment, &pin)
            .unwrap();
        drop(store);

        let reader = SqliteTaskStore::open_read_only(&db).unwrap();
        let rebuilt = build_pin(&plan, &origin).unwrap();
        assert_eq!(rebuilt, pin);
        assert!(
            reader
                .verify_local_executable_origin(&deployment, &rebuilt)
                .unwrap()
        );
        let wrong = flow_model::native_task::Deployment {
            incarnation: "wrong-incarnation".into(),
            ..deployment.clone()
        };
        assert!(matches!(
            reader.verify_local_executable_origin(&wrong, &rebuilt),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
        assert!(reader.ready(None, 10).unwrap().ready.is_empty());
        drop(reader);
        let mut store = SqliteTaskStore::open(&db).unwrap();
        let worker = store.register_worker("builder-fixture").unwrap();
        assert!(
            store
                .claim(&rebuilt.invocation().id, &worker, 1000)
                .unwrap()
                .is_none()
        );
        assert!(
            store
                .verify_local_executable_origin(&deployment, &rebuilt)
                .unwrap()
        );
    }

    #[test]
    fn port_origin_selects_actual_native_builder_entry_not_a_caller_invocation() {
        let source = "def other(): return 1\ndef upstream(): return 2\n";
        let raw = serde_json::json!({"version":1,"source":source,"tasks":[
            {"name":"other","inputs":{}},{"name":"upstream","inputs":{}}
        ]});
        let plan = Plan::read(raw.to_string().as_bytes()).unwrap();
        let mut graph = Graph::new(&plan).unwrap();
        let entry = entry_for(&graph, "upstream").unwrap();
        assert_eq!(entry.source, source);
        assert_eq!(entry.invocation.id.task, "upstream");
        assert_eq!(entry.invocation.id.revision, plan.digest().unwrap());
        assert_eq!(entry.invocation.definition, entry.invocation.id.revision);
        assert!(matches!(
            entry_for(&graph, "scope/upstream"),
            Err(Error("PORT_EXECUTABLE_ENTRY_NOT_FOUND"))
        ));
        graph.by_name.insert("upstream", graph.by_name["other"]);
        assert!(matches!(
            entry_for(&graph, "upstream"),
            Err(Error("PORT_EXECUTABLE_ENTRY_MISMATCH"))
        ));
    }
}
