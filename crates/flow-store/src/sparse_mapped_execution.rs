//! Private mapped preparation and consumer readback. No launcher or writer accepts this.
use super::*;
use flow_core::partition::ports::{Evidence, PortPlan, Requirements, pins::SubmissionPins};
use flow_model::{
    environment,
    protected_admission::{StableKey, WriteScope, WriteSet},
    workflow::partitions::ports::AssetSlice,
};

/// Selectors only. None of these chooses an executable identity or supplies
/// evidence that a selected slice exists.
#[derive(Clone, Copy)]
struct Request<'a> {
    retained_pins: &'a [u8],
    input: &'a TaskPort,
    slice: &'a AssetSlice,
    target: &'a PartitionSelection,
}

/// Independent controller policy, not a decode of retained pins or a
/// projection of the plan under verification.
#[derive(Clone, Copy)]
struct ReplayConfig<'a> {
    cut: PortCut<'a>,
    invocation: &'a InvocationId,
    ports: [MappedPortInput<'a>; 2],
}

#[derive(Debug, PartialEq, Eq)]
struct ReviewedExecutable {
    owner: TaskOwner,
    construction: String,
    request_digest: String,
    committed_sequence: i64,
    implementation: String,
    source: String,
    environment: String,
    callable: Value,
    outputs: Value,
}

#[derive(Debug, PartialEq, Eq)]
struct AcceptedSlice<'a> {
    slice: &'a AssetSlice,
    evidence: &'a MaterializationPin,
}

#[derive(Debug, PartialEq, Eq)]
struct PortBinding<'a> {
    input: &'a TaskPort,
    upstream: &'a TaskPort,
    relation: &'a str,
    anchors: &'a [PartitionSelection],
    // Empty is a checked NoDependencies, never an unknown requirement.
    selected: Vec<AcceptedSlice<'a>>,
}

struct ExactMappedExecution<'a> {
    executable: ReviewedExecutable,
    workspace_plan: &'a str,
    workspace_invocation: &'a InvocationId,
    replay: RetainedMappedInputs<'a>,
    cut: PortCut<'a>,
    bindings: Vec<PortBinding<'a>>,
    selected: (&'a TaskPort, &'a AssetSlice),
    target: PartitionSelection,
    declared_writes: WriteSet,
}

/// Trusted boundary: `plan` is the sparse fixture's fresh replay using exact
/// registry/acceptance reads, and `initial` is that replay's authenticated
/// workflow owner. Do not expose this as a constructor over client PortPlans.
/// `destination` declares a whole logical resource, not proof of where the
/// executable writes. The scope is stable across input/space/run revisions.
fn prepare<'a>(
    store: &Store<'_>,
    initial: &'a WorkflowInitialView,
    plan: &'a PortPlan<'a>,
    request: Request<'_>,
    configured: ReplayConfig<'a>,
    interpreter: &environment::Selection<'_>,
    destination: &StableKey,
) -> Result<ExactMappedExecution<'a>, Error> {
    let p = store.profile;
    let c = &store.connection;
    let cut = configured.cut;
    let replay = RetainedMappedInputs::verify(plan, cut, request.retained_pins, p.limits)?;
    let [node] = plan.batch() else {
        return Err(Error("MAPPED_EXECUTION_PLAN_MISMATCH"));
    };
    let [inputs] = plan.inputs() else {
        return Err(Error("MAPPED_EXECUTION_PLAN_MISMATCH"));
    };
    let workflow = &initial["command"];
    let prior = &initial["construction"];
    let workspace_plan = &initial["records"]["plan"];
    let target = PartitionSelection::parse(
        &workflow["arguments"]["task_partitions"][node.owner.task_path()],
        p.limits,
    )?;
    if &target != request.target
        || workflow["arguments"]["targets"]
            != object!([{"task_path":node.owner.task_path(),"output_name":"result"}])
    {
        return Err(Error("MAPPED_EXECUTION_TARGET_MISMATCH"));
    }
    if workflow["workspace"] != cut.namespace
        || initial["records"]["run"]["record_id"] != node.invocation.run
        || prior["definition"]["record_id"] != node.owner.definition_id()
        || node.invocation != configured.invocation
        || node.invocation.revision != node.owner.definition_id()
        || node.invocation.task != node.owner.task_path()
        || !node.outputs.is_empty()
    {
        return Err(Error("MAPPED_EXECUTION_PLAN_MISMATCH"));
    }
    let target_unit = object!({
        "task_path":node.owner.task_path(), "output_name":"result",
        "mapped_key":null, "partition_key":target.unit_key()
    });
    let mut units = workspace_plan["payload"]["units"]
        .as_array()
        .ok_or(Error("CORRUPT_STORE"))?
        .iter()
        .filter(|unit| unit["unit"] == target_unit);
    if units.next().is_none_or(|unit| unit["action"] != "EXECUTE") || units.next().is_some() {
        return Err(Error("MAPPED_EXECUTION_TARGET_MISMATCH"));
    }
    let operation = read_operation::Operation::begin_at_root(c, p, &store.root, Instant::now())?;
    let result = (|| {
        let id = string(&workflow["arguments"]["construction_id"])?;
        let retained = store
            .construction_outcome_shared(id, &prior["command"], p)?
            .ok_or(Error("MAPPED_EXECUTION_STALE_CONSTRUCTION"))?;
        let sequence = number(&retained["committed_sequence"])?;
        let owner = store.stamp();
        if retained["incarnation"] != owner.incarnation
            || number(&retained["owner_generation"])? != owner.generation
            || retained["request_digest"] != workflow["arguments"]["construction_request_digest"]
            || retained["definition"]["record_id"] != node.owner.definition_id()
            || !u64::try_from(sequence).is_ok_and(|n| (1..=cut.sequence).contains(&n))
        {
            return Err(Error("MAPPED_EXECUTION_STALE_CONSTRUCTION"));
        }
        let definition = &retained["definition"];
        // This finite prototype has no blueprint, expansion or provider entry.
        if !definition["payload"]["blueprint_provenance"].is_null()
            || !definition["payload"]["keyed_expansions"].is_null()
        {
            return Err(Error("UNSUPPORTED_MAPPED_EXECUTABLE"));
        }
        let task =
            flow_model::task_context::select_task(definition, node.owner.task_path(), p.limits)?;
        let environment_id = string(&retained["bindings"]["environment_id"])?;
        let descriptor = &retained["implementation_descriptor"];
        if task["implementation"]["kind"] != "python"
            || descriptor["kind"] != "PYTHON_AST_V1"
            || task["implementation"]["source_identity"] != retained["implementation_identity"]
            || task["implementation"]["environment_id"] != environment_id
            || task["dependency_contract"]["environment_id"] != environment_id
        {
            return Err(Error("UNSUPPORTED_MAPPED_EXECUTABLE"));
        }
        let environment = context_records::read(
            c,
            p,
            &owner,
            sequence,
            environment_id,
            context_records::Kind::Environment,
        )?;
        environment::match_selection(&environment, interpreter, p.limits)?;
        if descriptor["interpreter_identity"] != environment["payload"]["interpreter_identity"] {
            return Err(Error("UNSUPPORTED_MAPPED_EXECUTABLE"));
        }
        let source = context_records::read(
            c,
            p,
            &owner,
            sequence,
            string(&retained["bindings"]["source_id"])?,
            context_records::Kind::SourceSnapshot,
        )?;
        if source["payload"]["language"] != "python" {
            return Err(Error("UNSUPPORTED_MAPPED_EXECUTABLE"));
        }
        let callable = flow_model::task_context::callable(task)?;
        flow_model::task_context::check_resources(&task["resources"], p)?;
        let executable = ReviewedExecutable {
            owner: node.owner.clone(),
            construction: id.into(),
            request_digest: string(&retained["request_digest"])?.into(),
            committed_sequence: sequence,
            implementation: string(&retained["implementation_identity"])?.into(),
            source: string(&source["payload"]["original_digest"])?.into(),
            environment: environment_id.into(),
            callable,
            outputs: task["outputs"].clone(),
        };
        let declared = task["bindings"].as_object().ok_or(Error("CORRUPT_STORE"))?;
        if declared.len() != inputs.len() || inputs.len() != configured.ports.len() {
            return Err(Error("MAPPED_EXECUTION_PORT_MISMATCH"));
        }
        let mut bindings = Vec::new();
        let mut selected = None;
        for binding in configured.ports {
            let requirements = replay.input(configured.invocation, binding)?;
            if binding.input.owner() != node.owner
                || binding.upstream.owner().definition_id() != node.owner.definition_id()
                || bindings
                    .iter()
                    .any(|previous: &PortBinding<'_>| previous.input == binding.input)
                || declared.get(binding.input.name())
                    != Some(&object!({
                        "kind":"output","task_path":binding.upstream.owner().task_path(),
                        "output_name":binding.upstream.name(),"mapping_relation_id":binding.relation_revision
                    }))
            {
                return Err(Error("MAPPED_EXECUTION_PORT_MISMATCH"));
            }
            let mut accepted = Vec::new();
            if let Requirements::Required(slices) = requirements {
                for (slice, evidence) in slices {
                    let Evidence::Accepted(evidence) = evidence else {
                        return Err(Error("MAPPED_EXECUTION_EVIDENCE_UNAVAILABLE"));
                    };
                    if binding.input == request.input && *slice == request.slice {
                        // Inverse-many anchors do not prove this candidate
                        // belongs to the exact requested downstream target.
                        if binding.anchors != std::slice::from_ref(&target) {
                            return Err(Error("MAPPED_EXECUTION_TARGET_MISMATCH"));
                        }
                        selected = Some((binding.input, *slice));
                    }
                    accepted.push(AcceptedSlice { slice, evidence });
                }
            }
            bindings.push(PortBinding {
                input: binding.input,
                upstream: binding.upstream,
                relation: binding.relation_revision,
                anchors: binding.anchors,
                selected: accepted,
            });
        }
        let selected = selected.ok_or(Error("MAPPED_EXECUTION_PORT_MISMATCH"))?;
        Ok(ExactMappedExecution {
            executable,
            workspace_plan: string(&workspace_plan["record_id"])?,
            workspace_invocation: node.invocation,
            replay,
            cut,
            bindings,
            selected,
            target,
            declared_writes: WriteSet::new(
                StableKey::new(cut.namespace)?,
                &[WriteScope::Resource(destination.clone())],
            )?,
        })
    })();
    operation.finish(c, result)
}

fn string(value: &Value) -> Result<&str, Error> {
    value.as_str().ok_or(Error("CORRUPT_STORE"))
}

fn number(value: &Value) -> Result<i64, Error> {
    string(value)?.parse().map_err(|_| Error("CORRUPT_STORE"))
}

/// Consumer-side comparison only. The installed service would have to resolve
/// this confirmation independently and repeat it inside native admission.
struct ConfirmedDestination<'a> {
    owner: &'a TaskOwner,
    target: &'a PartitionSelection,
    writes: WriteSet,
}

fn require_confirmed_scope(
    input: &ExactMappedExecution<'_>,
    confirmed: Option<ConfirmedDestination<'_>>,
) -> Result<(), Error> {
    let confirmed = confirmed.ok_or(Error("MAPPED_DESTINATION_SCOPE_UNKNOWN"))?;
    if &input.executable.owner != confirmed.owner
        || &input.target != confirmed.target
        || input.declared_writes != confirmed.writes
    {
        return Err(Error("MAPPED_DESTINATION_SCOPE_MISMATCH"));
    }
    Ok(())
}

pub(super) fn check(
    sparse: &Sparse,
    store: &mut Store<'_>,
    path: &std::path::Path,
    before: Snapshot<'_>,
    original: Snapshot<'_>,
    workflow: &str,
    (binding, materialization): (&str, &str),
    native: Option<&Value>,
) {
    let p = store.profile;
    let interpreter_identity = identity::content_id(
        "fingerprint",
        &native.map_or_else(
            || object!({"fixture":"native interpreter observation"}),
            Value::clone,
        ),
        p.limits,
    )
    .unwrap();
    let interpreter_digest = identity::blob_digest(b"native fixture interpreter");
    let interpreter = environment::Selection {
        interpreter_identity: &interpreter_identity,
        interpreter_digest: native.map_or(interpreter_digest.as_str(), |observed| {
            observed["image"].as_str().unwrap()
        }),
        abi: native.map_or("fixture-abi", |observed| observed["abi"].as_str().unwrap()),
        profile_id: &p.profile_id,
    };
    // Test controller declaration; never take this from the candidate request.
    let destination = StableKey::new("fixture-business-sink").unwrap();
    let retain = |reader: &Snapshot<'_>| {
        sparse
            .with_plan(reader, workflow, binding, materialization, |plan, _, _| {
                Ok(SubmissionPins::prepare(plan, p.limits)?
                    .canonical_bytes()
                    .to_vec())
            })
            .unwrap()
    };
    let operation = original.read_operation().unwrap();
    let metadata = original.summary_fields().unwrap();
    let expected_cut = PortCut {
        namespace: string(&metadata["workspace_id"]).unwrap(),
        sequence: number(&metadata["last_sequence"])
            .unwrap()
            .try_into()
            .unwrap(),
    };
    let (initial, definition) = read_workflow(&original, &store.stamp(), workflow).unwrap();
    let definition_id = string(&definition["record_id"]).unwrap();
    let invocation = InvocationId {
        run: string(&initial["records"]["run"]["record_id"])
            .unwrap()
            .into(),
        revision: definition_id.into(),
        task: "down".into(),
    };
    let assigned = &initial["command"]["arguments"]["task_partitions"];
    let target = PartitionSelection::parse(&assigned["down"], p.limits).unwrap();
    let up = TaskOwner::new(definition_id, "up", p.limits).unwrap();
    let down = TaskOwner::new(definition_id, "down", p.limits).unwrap();
    let upstream = TaskPort::asset_output(&up, "other", p.limits).unwrap();
    let x_input = TaskPort::input(&down, "x", p.limits).unwrap();
    let y_input = TaskPort::input(&down, "y", p.limits).unwrap();
    let x = MappedPortInput {
        input: &x_input,
        upstream: &upstream,
        relation_revision: &sparse.mapping,
        anchors: std::slice::from_ref(&target),
    };
    // This second port has an explicit fixture policy. The workflow's task
    // assignment does not authenticate arbitrary per-port anchor lists.
    let north = PartitionSelection::parse(&selection(&sparse.days, &sparse.days_time, 1), p.limits)
        .unwrap();
    let y = MappedPortInput {
        input: &y_input,
        anchors: std::slice::from_ref(&north),
        ..x
    };
    let config = ReplayConfig {
        cut: expected_cut,
        invocation: &invocation,
        ports: [x, y],
    };
    let asset_key = read_asset_key(&original, binding, &upstream).unwrap();
    let slice = AssetSlice::new(
        &asset_key,
        Some(PartitionSelection::parse(&assigned["up"], p.limits).unwrap()),
    )
    .unwrap();
    operation.finish(&original.connection, Ok(())).unwrap();
    let missing_pins = retain(&before);
    let retained = retain(&original);
    let request = Request {
        retained_pins: &retained,
        input: &x_input,
        slice: &slice,
        target: &target,
    };
    let mut substituted = json::parse(&retained, p.limits).unwrap();
    substituted["invocations"][0]["asset_inputs"][0]["selection"]["slices"][0]["evidence"]["pin"]
        ["materialization_id"] =
        format!("materialization:{}", identity::blob_digest(b"unrelated")).into();
    let substituted = identity::canonical(&substituted, p.limits).unwrap();
    let before_cut = PortCut {
        sequence: before.cut.try_into().unwrap(),
        ..expected_cut
    };
    sparse
        .with_plan(
            &before,
            workflow,
            binding,
            materialization,
            |plan, initial, _| {
                let request = Request {
                    retained_pins: &missing_pins,
                    ..request
                };
                assert_eq!(
                    prepare(
                        store,
                        initial,
                        plan,
                        request,
                        ReplayConfig {
                            cut: before_cut,
                            ..config
                        },
                        &interpreter,
                        &destination
                    )
                    .err(),
                    Some(Error("MAPPED_EXECUTION_EVIDENCE_UNAVAILABLE"))
                );
                Ok(())
            },
        )
        .unwrap();
    drop(original);
    let replacement = if native.is_none() {
        let (_, space, time) = sparse.discover_north(store);
        let fresh = Snapshot::open(path, p).unwrap();
        assert_eq!(
            day_window(&fresh, &time, 259200).unwrap()["subset"]["member_indices"],
            object!([0, 1, 2, 3])
        );
        sparse
            .with_plan(
                &fresh,
                workflow,
                binding,
                materialization,
                |plan, initial, _| {
                    assert_eq!(
                        prepare(
                            store,
                            initial,
                            plan,
                            request,
                            config,
                            &interpreter,
                            &destination
                        )
                        .err(),
                        Some(Error("MAPPED_INPUT_REPLAY_CUT_MISMATCH"))
                    );
                    Ok(())
                },
            )
            .unwrap();
        Some((space, time))
    } else {
        // The independent CLI fixture opens the current cut. Do not advance
        // that export workspace; historical selection below is test-local.
        None
    };
    let mut accepted = Snapshot::open(path, p).unwrap();
    if replacement.is_some() {
        accepted.cut = expected_cut.sequence.try_into().unwrap();
    }
    let replacement_slice = replacement.map(|(space, time)| {
        assert_eq!(
            accepted.asset_record(&space),
            Err(Error("CONTEXT_NOT_AT_CUT"))
        );
        AssetSlice::new(
            &asset_key,
            Some(PartitionSelection::parse(&selection(&space, &time, 0), p.limits).unwrap()),
        )
        .unwrap()
    });
    let changes = store.connection.total_changes();
    let executable = sparse
        .with_plan(
            &accepted,
            workflow,
            binding,
            materialization,
            |plan, initial, cut| {
                let prepared = prepare(store, initial, plan, request, config, &interpreter, &destination)?;
                assert_eq!(prepared.cut, expected_cut);
                assert_eq!(cut, expected_cut);
                assert_eq!(prepared.replay.submission_pins().canonical_bytes(), retained);
                assert_eq!(
                    prepared.workspace_plan,
                    initial["records"]["plan"]["record_id"]
                );
                assert_eq!(
                    prepared.workspace_invocation.run,
                    initial["records"]["run"]["record_id"]
                );
                assert_eq!(
                    prepared.workspace_invocation.revision,
                    prepared.executable.owner.definition_id()
                );
                assert_eq!(prepared.executable.owner.task_path(), "down");
                assert_eq!(
                    prepared.executable.implementation,
                    initial["construction"]["implementation_identity"]
                );
                assert_eq!(
                    prepared.executable.environment,
                    initial["construction"]["bindings"]["environment_id"]
                );
                assert_eq!(
                    prepared.executable.source,
                    identity::blob_digest(if native.is_some() {
                        NATIVE_SOURCE.as_bytes()
                    } else {
                        b"def up(context): return None\ndef down(context): return None\n"
                    })
                );
                assert_eq!(
                    prepared.executable.callable,
                    object!({"module":"rustflow_captured","qualname":"down.__wrapped__"})
                );
                assert_eq!(prepared.target, target);
                assert_eq!(prepared.selected, (&x_input, &slice));
                let [x, y] = prepared.bindings.as_slice() else {
                    panic!("wrong port count")
                };
                assert_eq!([x.input.name(), y.input.name()], ["x", "y"]);
                assert_eq!(x.upstream.name(), "other");
                assert_eq!(y.upstream, x.upstream);
                assert_eq!(x.relation, sparse.mapping);
                assert_eq!(y.relation, x.relation);
                assert_eq!(x.anchors, std::slice::from_ref(&target));
                assert_eq!(y.anchors[0].member_index(), 1);
                assert_eq!(x.selected.len(), 1);
                assert_eq!(x.selected[0].slice, &slice);
                assert_eq!(x.selected[0].evidence.materialization_id(), materialization);
                assert!(y.selected.is_empty());

                // A separate fixture consumer configuration, not a copy of the declaration.
                let configured_owner = TaskOwner::new(
                    string(&initial["construction"]["definition"]["record_id"])?,
                    "down",
                    p.limits,
                )?;
                let confirm = |resource| ConfirmedDestination {
                    owner: &configured_owner,
                    target: &target,
                    writes: WriteSet::new(
                        StableKey::new(cut.namespace).unwrap(),
                        &[WriteScope::Resource(StableKey::new(resource).unwrap())],
                    )
                    .unwrap(),
                };
                require_confirmed_scope(&prepared, Some(confirm("fixture-business-sink")))?;
                assert_eq!(
                    require_confirmed_scope(&prepared, None),
                    Err(Error("MAPPED_DESTINATION_SCOPE_UNKNOWN"))
                );
                assert_eq!(
                    require_confirmed_scope(&prepared, Some(confirm("other-sink"))),
                    Err(Error("MAPPED_DESTINATION_SCOPE_MISMATCH"))
                );
                assert_eq!(
                    require_confirmed_scope(
                        &prepared,
                        Some(ConfirmedDestination {
                            target: &y.anchors[0],
                            ..confirm("fixture-business-sink")
                        })
                    ),
                    Err(Error("MAPPED_DESTINATION_SCOPE_MISMATCH"))
                );

                for (request, error) in [
                    (
                        Request {
                            retained_pins: &substituted,
                            ..request
                        },
                        "PORT_PINS_MISMATCH",
                    ),
                    (
                        Request {
                            retained_pins: &missing_pins,
                            ..request
                        },
                        "PORT_PINS_MISMATCH",
                    ),
                    (
                        Request {
                            input: y.input,
                            ..request
                        },
                        "MAPPED_EXECUTION_PORT_MISMATCH",
                    ),
                    (
                        Request {
                            target: &y.anchors[0],
                            ..request
                        },
                        "MAPPED_EXECUTION_TARGET_MISMATCH",
                    ),
                ] {
                    assert_eq!(
                        prepare(store, initial, plan, request, config, &interpreter, &destination).err(),
                        Some(Error(error))
                    );
                }
                let [configured_x, configured_y] = config.ports;
                for ports in [
                    [MappedPortInput { relation_revision: &sparse.excluded, ..configured_x }, configured_y],
                    [configured_x, MappedPortInput { anchors: std::slice::from_ref(&target), ..configured_y }],
                    [configured_x, configured_x],
                ] {
                    let expected = if ports[0].input == ports[1].input {
                        "MAPPED_EXECUTION_PORT_MISMATCH"
                    } else {
                        "MAPPED_INPUT_REPLAY_BINDING_MISMATCH"
                    };
                    assert_eq!(
                        prepare(store, initial, plan, request, ReplayConfig { ports, ..config }, &interpreter, &destination).err(),
                        Some(Error(expected)),
                    );
                }
                if let Some(replacement) = &replacement_slice {
                    assert_eq!(
                        prepare(store, initial, plan, Request { slice: replacement, ..request }, config, &interpreter, &destination).err(),
                        Some(Error("MAPPED_EXECUTION_PORT_MISMATCH")),
                    );
                }
                let wrong_interpreter = environment::Selection {
                    interpreter_digest: &identity::blob_digest(b"other image"),
                    ..interpreter
                };
                assert_eq!(
                    prepare(
                        store,
                        initial,
                        plan,
                        request,
                        config,
                        &wrong_interpreter,
                        &destination
                    )
                    .err(),
                    Some(Error("ENVIRONMENT_MISMATCH"))
                );
                if let Some(observation) = native {
                    let pin = x.selected[0].evidence;
                    let receipt = accepted.task_completion(pin.commit())?.unwrap();
                    let result = &receipt["outputs"][x.upstream.name()]["result"];
                    let value = identity::canonical(&result["payload"]["value"], p.limits)?;
                    let environment = store.resolve_environment(
                        &prepared.executable.environment,
                        interpreter.interpreter_identity,
                        interpreter.interpreter_digest,
                        interpreter.abi,
                    )?;
                    let offer = object!({
                        "executable": {
                            "owner":prepared.executable.owner,
                            "construction":prepared.executable.construction,
                            "request_digest":prepared.executable.request_digest,
                            "committed_sequence":prepared.executable.committed_sequence,
                            "implementation":prepared.executable.implementation,
                            "source":prepared.executable.source,
                            "environment":environment,
                            "callable":prepared.executable.callable,
                            "outputs":prepared.executable.outputs,
                        },
                        "observation":observation,
                        "workspace_plan":prepared.workspace_plan,
                        "workspace_invocation":prepared.workspace_invocation,
                        "target":prepared.target,
                        "pins":std::str::from_utf8(prepared.replay.submission_pins().canonical_bytes()).unwrap(),
                        "writes":{"namespace":prepared.declared_writes.namespace().as_str(),
                                  "resource":destination.as_str()},
                        "input":{
                            "port":x.input,
                            "upstream":x.upstream,
                            "slice":x.selected[0].slice,
                            "pin":pin,
                            "binding":binding,
                            "receipt_digest":identity::blob_digest(&identity::canonical(&receipt, p.limits)?),
                            "result_id":result["record_id"],
                            "value_digest":identity::blob_digest(&value),
                        },
                        "value_bytes":std::str::from_utf8(&value).unwrap(),
                    });
                    std::fs::write(path.join("mapped-origin-test.json"), offer.to_string()).unwrap();
                }
                Ok(prepared.executable)
            },
        )
        .unwrap();
    assert_eq!(store.connection.total_changes(), changes);
    assert_eq!(before.connection.total_changes(), 0);
    assert_eq!(accepted.connection.total_changes(), 0);
    if native.is_some() {
        // Keep this exact cut for the independent read-only CLI consumer.
        return;
    }
    let old_generation = store.stamp().generation;
    // Isolate the native fence transition; normal open would refuse the
    // deliberately unfinished SOURCE/workflow in this fixture.
    store.stamp = acquire_generation(&store.root, &store._owner, &mut store.connection, p).unwrap();
    assert!(store.stamp().generation > old_generation);
    // Original pinned history still reads exactly; it no longer supplies a
    // current construction under this producer's bounded same-owner policy.
    let mut accepted = Snapshot::open(path, p).unwrap();
    accepted.cut = expected_cut.sequence.try_into().unwrap();
    assert_eq!(retain(&accepted), retained);
    sparse
        .with_plan(
            &accepted,
            workflow,
            binding,
            materialization,
            |plan, initial, _| {
                assert_eq!(
                    initial["construction"]["definition"]["record_id"],
                    executable.owner.definition_id()
                );
                assert_eq!(
                    prepare(
                        store,
                        initial,
                        plan,
                        request,
                        config,
                        &interpreter,
                        &destination
                    )
                    .err(),
                    Some(Error("MAPPED_EXECUTION_STALE_CONSTRUCTION"))
                );
                Ok(())
            },
        )
        .unwrap();
}
