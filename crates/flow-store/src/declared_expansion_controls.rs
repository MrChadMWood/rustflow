//! Selected declared roles over genuine native construction and file completion.
//! Process observations are controller-synthetic; no Python execution claim.
use super::cancellation_controls::image;
use super::*;
use std::cell::Cell;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    Single,
    Batch,
    DifferentProducer,
    DifferentOutput,
    CanceledCandidate,
}

thread_local! {
    static REQUESTED: Cell<bool> = const { Cell::new(false) };
    static MODE: Cell<Mode> = const { Cell::new(Mode::Single) };
}

pub(super) fn requested() -> bool {
    REQUESTED.with(Cell::get)
}

fn fixture(rows: &'static [u8], mode: Mode) {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            REQUESTED.with(|requested| requested.set(false));
            MODE.with(|mode| mode.set(Mode::Single));
        }
    }
    REQUESTED.with(|requested| assert!(!requested.replace(true)));
    MODE.with(|selected| selected.set(mode));
    let _reset = Reset;
    genuine_fixture_configured(FixtureSettings {
        pure: false,
        value_len: 64,
        file_completion_abort: Some(false),
        mapped: false,
        diagnostic_budget: None,
        completion_scope: false,
        task_candidate: true,
        cancellation_controls: false,
        sealing: true,
        guard_measurement: false,
        discovery: Some((rows, None)),
        // The new module supplies discovery inputs itself. Keeping this empty
        // avoids enabling unrelated asset-graph fixture branches.
        discovery_inputs: &[],
    });
}

#[test]
fn selected_declared_roles_reserve_before_seal_and_publish_real_discovery() {
    fixture(
        b"{\"key\":\"a\",\"inputs\":{\"label\":{\"tag\":\"text\",\"value\":\"one\"}}}\n",
        Mode::Single,
    );
}

#[test]
fn selected_declared_empty_discovery_rejects_wrong_input_names_at_role_gate() {
    fixture(b"", Mode::Single);
}

#[test]
fn selected_two_family_batch_rejects_nonempty_proper_prefix_before_allocation() {
    fixture(
        b"{\"key\":\"a\",\"inputs\":{\"label\":{\"tag\":\"text\",\"value\":\"one\"}}}\n",
        Mode::Batch,
    );
}

#[test]
fn selected_discovery_role_rejects_another_genuine_completed_producer() {
    fixture(
        b"{\"key\":\"a\",\"inputs\":{\"label\":{\"tag\":\"text\",\"value\":\"one\"}}}\n",
        Mode::DifferentProducer,
    );
}

#[test]
fn selected_discovery_role_rejects_another_genuine_file_output_of_the_same_producer() {
    fixture(
        b"{\"key\":\"a\",\"inputs\":{\"label\":{\"tag\":\"text\",\"value\":\"one\"}}}\n",
        Mode::DifferentOutput,
    );
}

#[test]
fn held_public_declared_candidate_revalidates_after_genuine_template_cancellation() {
    fixture(
        b"{\"key\":\"a\",\"inputs\":{\"label\":{\"tag\":\"text\",\"value\":\"one\"}}}\n",
        Mode::CanceledCandidate,
    );
}

fn multiple_families() -> bool {
    matches!(MODE.with(Cell::get), Mode::Batch | Mode::DifferentProducer)
}

pub(super) fn file_output_names() -> &'static [&'static str] {
    if MODE.with(Cell::get) == Mode::DifferentOutput {
        &["result", "other"]
    } else {
        &["result"]
    }
}

pub(super) fn file_proposal(proposal: &mut Value) {
    if MODE.with(Cell::get) == Mode::DifferentOutput {
        let slots = proposal["payload"]["entries"]["output_slots"]["items"]
            .as_array_mut()
            .unwrap();
        let mut other = slots[0].clone();
        other["entries"]["output_name"]["value"] = "other".into();
        slots.insert(0, other);
    }
}

pub(super) fn target(command: &mut Value) {
    if multiple_families() {
        command["arguments"]["targets"]
            .as_array_mut()
            .unwrap()
            .push(object!({"task_path":"down2","output_name":"result"}));
    }
}

pub(super) fn commands(commands: &mut Value) {
    if multiple_families() {
        commands["down2"] = event("command", 31).into();
    }
    if MODE.with(Cell::get) == Mode::DifferentProducer {
        commands["up2"] = event("command", 32).into();
    }
}

pub(super) fn configure(store: &mut Store<'_>) {
    if !requested() {
        return;
    }
    discovery_controls::enable_family_fixture(store, true);
    // Explicit matched test-owned successor, not a product migration. Install
    // before construction so require_definition is exercised, not bypassed.
    let path = store.root.path("format.json");
    let mut format = json::parse(&fs::read(&path).unwrap()[5..], store.profile.limits).unwrap();
    for name in [
        crate::storage_format::DECLARED_EXPANSIONS,
        crate::storage_format::EXPANSION_CONTROL_JOIN,
        crate::storage_format::EXPANSION_COLLECTION_DATA,
    ] {
        format["record_contracts"]["required_contracts"][name] = object!(1);
    }
    if MODE.with(Cell::get) == Mode::CanceledCandidate {
        format["record_contracts"]["required_contracts"][crate::storage_format::UNSTARTED_CANCEL] =
            object!(1);
    }
    format["record_contracts_digest"] = crate::storage_format::digest(&format["record_contracts"])
        .unwrap()
        .into();
    let mut genesis = file_outputs::read_fact(
        &store.connection,
        store.profile,
        1,
        "WORKSPACE_INITIALIZED",
        format["workspace_id"].as_str().unwrap(),
    )
    .unwrap();
    genesis["record_contracts"] = format["record_contracts"].clone();
    genesis["record_contracts_digest"] = format["record_contracts_digest"].clone();
    let bytes = canonical(&genesis, store.profile).unwrap();
    assert_eq!(
        store
            .connection
            .execute(
                "UPDATE facts SET canonical_body=?1,body_digest=?2 WHERE sequence=1",
                params![&bytes, identity::blob_digest(&bytes)],
            )
            .unwrap(),
        1
    );
    let mut bytes = crate::storage_format::HEADER_MAGIC.to_vec();
    bytes.extend(canonical(&format, store.profile).unwrap());
    fs::write(path, bytes).unwrap();
    check_header(&store.connection, &format, store.profile).unwrap();
}

pub(super) fn definition(definition: &mut Value, p: &OperationalProfile) {
    if !requested() {
        return;
    }
    definition["payload"]["keyed_expansions"] = object!({"format_version":1,
        "templates":[{"task_path":"down","producer":{"task_path":"up",
        "output_name":"result"},"input_names":["label"]}]});
    definition["payload"]["edges"]
        .as_array_mut()
        .unwrap()
        .push(object!({
        "from_task":"up","to_task":"down","kind":"CONTROL",
        "output_name":null,"input_name":null}));
    if multiple_families() {
        let mut second = definition["payload"]["tasks"]
            .as_array()
            .unwrap()
            .iter()
            .find(|task| task["path"] == "down")
            .unwrap()
            .clone();
        second["path"] = "down2".into();
        let tasks = definition["payload"]["tasks"].as_array_mut().unwrap();
        tasks.push(second);
        tasks.sort_by(|left, right| left["path"].as_str().cmp(&right["path"].as_str()));
        let extra: Vec<_> = definition["payload"]["edges"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|edge| edge["to_task"] == "down")
            .map(|edge| {
                let mut edge = edge.clone();
                edge["to_task"] = "down2".into();
                edge
            })
            .collect();
        definition["payload"]["edges"]
            .as_array_mut()
            .unwrap()
            .extend(extra);
        definition["payload"]["keyed_expansions"]["templates"].as_array_mut().unwrap()
            .push(object!({"task_path":"down2","producer":{"task_path":"up","output_name":"result"},"input_names":["label"]}));
        if MODE.with(Cell::get) == Mode::DifferentProducer {
            let tasks = definition["payload"]["tasks"].as_array_mut().unwrap();
            let mut producer = tasks
                .iter()
                .find(|task| task["path"] == "up")
                .unwrap()
                .clone();
            producer["path"] = "up2".into();
            tasks.push(producer);
            let second = tasks
                .iter_mut()
                .find(|task| task["path"] == "down2")
                .unwrap();
            for binding in second["bindings"].as_object_mut().unwrap().values_mut() {
                if binding["kind"] == "output" && binding["task_path"] == "up" {
                    binding["task_path"] = "up2".into();
                }
            }
            for edge in definition["payload"]["edges"].as_array_mut().unwrap() {
                if edge["to_task"] == "down2" && edge["from_task"] == "up" {
                    edge["from_task"] = "up2".into();
                }
            }
            definition["payload"]["keyed_expansions"]["templates"][1]["producer"]["task_path"] =
                "up2".into();
        }
    }
    if MODE.with(Cell::get) == Mode::DifferentOutput {
        let producer = definition["payload"]["tasks"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|task| task["path"] == "up")
            .unwrap();
        let mut other = producer["outputs"][0].clone();
        other["name"] = "other".into();
        producer["outputs"].as_array_mut().unwrap().insert(0, other);
        let bytes = producer["resources"]["staging_bytes"]
            .as_str()
            .unwrap()
            .parse::<usize>()
            .unwrap();
        producer["resources"]["staging_bytes"] = (bytes * 2).to_string().into();
        definition["payload"]["keyed_expansions"]["templates"][0]["producer"]["output_name"] =
            "other".into();
    }
    definition["record_id"] = identity::content_id("definition", &definition["payload"], p.limits)
        .unwrap()
        .into();
}

pub(super) fn check(store: &mut Store<'_>, completion: &Value, spec: AdmissionSpec<'_>) {
    if MODE.with(Cell::get) == Mode::CanceledCandidate {
        check_canceled_candidate(store, completion);
        return;
    }
    if MODE.with(Cell::get) == Mode::DifferentOutput {
        check_wrong_output(store, completion);
        return;
    }
    if MODE.with(Cell::get) == Mode::DifferentProducer {
        check_wrong_producer(store, completion);
        return;
    }
    if MODE.with(Cell::get) == Mode::Batch {
        check_proper_prefix(store, completion);
        return;
    }
    let owner = store.stamp();
    let workflow = completion["command"]["arguments"]["workflow_id"]
        .as_str()
        .unwrap();
    let producer = completion["command"]["command_id"].as_str().unwrap();
    let initial = workflows::initial(&store.connection, store.profile, workflow)
        .unwrap()
        .unwrap();
    let definition = initial["construction"]["definition"].clone();
    let roles = initial["declared_expansions"].clone();
    let discovery = roles["templates"]["down"]["discovery_intent"]
        .as_str()
        .unwrap();
    let seal = roles["seal_intent"].as_str().unwrap();
    assert_eq!(roles["templates"]["down"]["producer_command_id"], producer);
    assert_eq!(
        roles["templates"]["down"]["template_command_id"],
        event("command", 20)
    );
    assert!(store.workflow_expansion_seal(seal).unwrap().is_none());

    // Positive native neighbours first: both genuine producer acceptance and
    // ordinary registration of this exact unchanged definition have succeeded.
    store
        .register_definition(&owner, &event("command", 280), &definition)
        .unwrap();
    let inputs = vec!["label".to_owned()];
    let prepared = store
        .prepare_keyed_discovery(producer, "result", &inputs)
        .unwrap();
    let rows = prepared.summary().rows;
    drop(prepared);
    store.workflow_progress_view(workflow).unwrap();
    let header = fs::read(store.root.path("format.json")).unwrap();
    let before = image(&store.connection);
    for id in [discovery, seal] {
        assert_eq!(
            store.register_definition(&owner, id, &definition).err(),
            Some(Error("DECLARED_EXPANSION_ROLE_RESERVED"))
        );
        assert_eq!(image(&store.connection), before);
    }

    // Same valid construction/input references, first using its original
    // workflow command, then a fresh standalone command. Neither may execute
    // the declared template before a seal, including through direct admission.
    let mut command = spec.command.clone();
    command["command_id"] = event("command", 20).into();
    command["arguments"]["task_path"] = "down".into();
    command["arguments"]["input_results"] = object!({
        "x":{"producer_command_id":producer,"output_name":"result",
            "result_id":completion["outputs"]["result"]["result"]["record_id"]},
        "y":{"producer_command_id":producer,"output_name":"result",
            "result_id":completion["outputs"]["result"]["result"]["record_id"]}});
    let binding = Binding {
        channel_id: event("channel", 281),
        incarnation: owner.incarnation.clone(),
        owner_generation: owner.generation as u64,
        run_id: spec.binding.run_id.clone(),
        attempt_id: event("attempt", 281),
        segment_id: event("segment", 281),
        task_path: "down".into(),
    };
    let mut spawn = spec.spawn_request.clone();
    spawn["bootstrap"]["binding"] = object!({"channel_id":binding.channel_id,
        "incarnation":binding.incarnation,"owner_generation":binding.owner_generation.to_string(),
        "run_id":binding.run_id,"attempt_id":binding.attempt_id,
        "segment_id":binding.segment_id,"task_path":binding.task_path});
    for standalone in [false, true] {
        if standalone {
            command["command_id"] = event("command", 282).into();
            command["arguments"]
                .as_object_mut()
                .unwrap()
                .remove("workflow_id");
        }
        assert_eq!(
            store
                .review_construction_task(
                    &owner,
                    &command,
                    spec.selection.interpreter_identity,
                    spec.selection.interpreter_digest,
                    spec.selection.abi
                )
                .err(),
            Some(Error(if standalone {
                "DECLARED_EXPANSION_TEMPLATE_RESERVED"
            } else {
                "INTENT_COLLISION"
            }))
        );
        assert_eq!(image(&store.connection), before);
        assert_eq!(
            store
                .admit_construction_task(
                    &owner,
                    AdmissionSpec {
                        command: &command,
                        selection: Selection {
                            interpreter_identity: spec.selection.interpreter_identity,
                            interpreter_digest: spec.selection.interpreter_digest,
                            abi: spec.selection.abi,
                            profile_id: spec.selection.profile_id,
                        },
                        binding: &binding,
                        launch_intent_id: &event("command", 283),
                        spawn_request: &spawn,
                    }
                )
                .err(),
            Some(Error(if standalone {
                "DECLARED_EXPANSION_TEMPLATE_RESERVED"
            } else {
                "DECLARED_EXPANSION_ROLE_RESERVED"
            }))
        );
        assert_eq!(image(&store.connection), before);
    }

    // Empty streams genuinely validate with another input schema. This makes
    // the mismatch reach native role/source matching, not JSON-row parsing.
    if rows == 0 {
        let wrong = store
            .prepare_keyed_discovery(producer, "result", &["other".to_owned()])
            .unwrap();
        assert_eq!(
            store
                .publish_keyed_discovery(&owner, discovery, wrong)
                .err(),
            Some(Error("DECLARED_EXPANSION_SOURCE_MISMATCH"))
        );
        assert_eq!(image(&store.connection), before);
    }
    let prepared = store
        .prepare_keyed_discovery(producer, "result", &inputs)
        .unwrap();
    assert_eq!(
        store
            .publish_keyed_discovery(&owner, &event("command", 284), prepared)
            .err(),
        Some(Error("DECLARED_EXPANSION_ROLE_MISMATCH"))
    );
    assert_eq!(image(&store.connection), before);

    let prepared = store
        .prepare_keyed_discovery(producer, "result", &inputs)
        .unwrap();
    assert_eq!(
        store.publish_keyed_discovery(&owner, seal, prepared).err(),
        Some(Error("DECLARED_EXPANSION_ROLE_RESERVED"))
    );
    assert_eq!(image(&store.connection), before);

    // Rehash the adversarial projection coherently: digest checking alone is
    // insufficient. Every read must still authenticate initial role metadata.
    for damage in ["substitute", "delete"] {
        store
            .connection
            .execute_batch("SAVEPOINT declared_role_damage")
            .unwrap();
        let key = format!("declared-keyed-role:{discovery}");
        if damage == "delete" {
            assert_eq!(store.connection.execute("DELETE FROM read_projection_versions WHERE projection_name='metadata' AND entity_key=?1", [&key]).unwrap(), 1);
        } else {
            let bytes: Vec<u8> = store.connection.query_row("SELECT body FROM read_projection_versions WHERE projection_name='metadata' AND entity_key=?1", [&key], |row| row.get(0)).unwrap();
            let mut role = json::parse(&bytes, store.profile.limits).unwrap();
            role["role"] = "SEAL".into();
            let bytes = canonical(&role, store.profile).unwrap();
            assert_eq!(store.connection.execute("UPDATE read_projection_versions SET body=?1,body_digest=?2 WHERE projection_name='metadata' AND entity_key=?3",
                params![&bytes, identity::blob_digest(&bytes), &key]).unwrap(), 1);
        }
        let corrupt = image(&store.connection);
        assert_eq!(
            store.workflow_progress_view(workflow).err(),
            Some(Error("CORRUPT_STORE")),
            "{damage}"
        );
        assert_eq!(image(&store.connection), corrupt);
        store
            .connection
            .execute_batch("ROLLBACK TO declared_role_damage; RELEASE declared_role_damage")
            .unwrap();
        assert_eq!(image(&store.connection), before);
    }

    let prepared = store
        .prepare_keyed_discovery(producer, "result", &inputs)
        .unwrap();
    store
        .publish_keyed_discovery(&owner, discovery, prepared)
        .unwrap();
    assert!(store.keyed_discovery(discovery).unwrap().is_some());
    let before = image(&store.connection);
    // A one-template fixture proves empty-batch omission and substituted-role
    // refusal, but NOT nonempty proper-prefix omission across two families.
    let wrong_discovery = event("command", 284);
    for requests in [
        vec![],
        vec![KeyedExpansionRequest {
            template_path: "down",
            discovery_intent: &wrong_discovery,
        }],
    ] {
        assert_eq!(
            store
                .prepare_workflow_keyed_expansions(workflow, &requests)
                .err(),
            Some(Error("DECLARED_EXPANSION_BATCH_MISMATCH"))
        );
        assert_eq!(image(&store.connection), before);
    }
    let prepared = store
        .prepare_workflow_keyed_expansions(
            workflow,
            &[KeyedExpansionRequest {
                template_path: "down",
                discovery_intent: discovery,
            }],
        )
        .unwrap();
    store
        .seal_workflow_keyed_expansions(&owner, seal, prepared)
        .unwrap();
    assert!(store.workflow_expansion_seal(seal).unwrap().is_some());
    assert_eq!(fs::read(store.root.path("format.json")).unwrap(), header);
}

fn check_proper_prefix(store: &mut Store<'_>, completion: &Value) {
    let owner = store.stamp();
    let workflow = completion["command"]["arguments"]["workflow_id"]
        .as_str()
        .unwrap();
    let producer = completion["command"]["command_id"].as_str().unwrap();
    let initial = workflows::initial(&store.connection, store.profile, workflow)
        .unwrap()
        .unwrap();
    let roles = &initial["declared_expansions"];
    assert_eq!(roles["templates"].as_object().unwrap().len(), 2);
    let discovery = |path: &str| {
        roles["templates"][path]["discovery_intent"]
            .as_str()
            .unwrap()
    };
    for path in ["down", "down2"] {
        let prepared = store
            .prepare_keyed_discovery(producer, "result", &["label".into()])
            .unwrap();
        store
            .publish_keyed_discovery(&owner, discovery(path), prepared)
            .unwrap();
    }
    let first = KeyedExpansionRequest {
        template_path: "down",
        discovery_intent: discovery("down"),
    };
    let second = KeyedExpansionRequest {
        template_path: "down2",
        discovery_intent: discovery("down2"),
    };
    let before = image(&store.connection);
    for requests in [vec![first], vec![second]] {
        assert_eq!(
            store
                .prepare_workflow_keyed_expansions(workflow, &requests)
                .err(),
            Some(Error("DECLARED_EXPANSION_BATCH_MISMATCH"))
        );
        assert_eq!(image(&store.connection), before);
        for kind in [
            "WORKFLOW_KEYED_EXPANSION_SEALED",
            "WORKFLOW_EXPANSION_CHILD_ALLOCATED",
        ] {
            assert_eq!(
                store
                    .connection
                    .query_row("SELECT count(*) FROM facts WHERE kind=?1", [kind], |row| {
                        row.get::<_, i64>(0)
                    })
                    .unwrap(),
                0
            );
        }
    }
    // An existing intent is not authentication. Corrupt the retained record
    // beneath two genuine publications and require automatic activation to
    // refuse without native writes or a seal/child prefix.
    let record = store.keyed_discovery(discovery("down")).unwrap().unwrap();
    let record_id = record["record"]["record_id"].as_str().unwrap();
    store
        .connection
        .execute_batch("SAVEPOINT existing_discovery_corrupt")
        .unwrap();
    assert_eq!(
        store
            .connection
            .execute(
                "UPDATE records SET body_digest=?1 WHERE record_id=?2",
                params![format!("sha256:{}", "0".repeat(64)), record_id]
            )
            .unwrap(),
        1
    );
    let corrupt = image(&store.connection);
    assert_eq!(
        store.activate_declared_keyed_expansions(workflow),
        Err(Error("CORRUPT_STORE"))
    );
    assert_eq!(image(&store.connection), corrupt);
    store
        .connection
        .execute_batch("ROLLBACK TO existing_discovery_corrupt; RELEASE existing_discovery_corrupt")
        .unwrap();
    assert_eq!(image(&store.connection), before);
    let requests = [
        KeyedExpansionRequest {
            template_path: "down",
            discovery_intent: discovery("down"),
        },
        KeyedExpansionRequest {
            template_path: "down2",
            discovery_intent: discovery("down2"),
        },
    ];
    let candidate = store
        .prepare_workflow_keyed_expansions(workflow, &requests)
        .unwrap();
    let expected = flow_model::expansion_seal::WorkflowExpansionRecord::new(
        candidate.seal_contract(),
        store.profile.limits,
    )
    .unwrap();
    let seal = roles["seal_intent"].as_str().unwrap();
    assert_eq!(store.activate_declared_keyed_expansions(workflow), Ok(true));
    let sealed = store.workflow_expansion_seal(seal).unwrap().unwrap();
    assert_eq!(sealed["record"], *expected.record());
    let after = image(&store.connection);
    assert_eq!(
        store
            .cancel_unstarted_workflow_task(&owner, workflow, "down")
            .err(),
        Some(Error("WORKFLOW_TEMPLATE_SEALED"))
    );
    assert_eq!(image(&store.connection), after);
    // Public candidates retain their independent authenticated replay path.
    assert_eq!(
        store
            .seal_workflow_keyed_expansions(&owner, seal, candidate)
            .unwrap(),
        sealed
    );
    assert_eq!(image(&store.connection), after);
}

fn check_wrong_producer(store: &mut Store<'_>, completion: &Value) {
    let owner = store.stamp();
    let workflow = completion["command"]["arguments"]["workflow_id"]
        .as_str()
        .unwrap();
    let producer = completion["command"]["command_id"].as_str().unwrap();
    let initial = workflows::initial(&store.connection, store.profile, workflow)
        .unwrap()
        .unwrap();
    let roles = &initial["declared_expansions"]["templates"];
    assert_eq!(roles["down"]["producer_command_id"], producer);
    assert_ne!(roles["down2"]["producer_command_id"], producer);
    let before = image(&store.connection);
    let prepared = store
        .prepare_keyed_discovery(producer, "result", &["label".into()])
        .unwrap();
    assert_eq!(
        store
            .publish_keyed_discovery(
                &owner,
                roles["down2"]["discovery_intent"].as_str().unwrap(),
                prepared
            )
            .err(),
        Some(Error("DECLARED_EXPANSION_SOURCE_MISMATCH"))
    );
    assert_eq!(image(&store.connection), before);
    let prepared = store
        .prepare_keyed_discovery(producer, "result", &["label".into()])
        .unwrap();
    let correct = roles["down"]["discovery_intent"].as_str().unwrap();
    store
        .publish_keyed_discovery(&owner, correct, prepared)
        .unwrap();
    assert!(store.keyed_discovery(correct).unwrap().is_some());
}

fn check_wrong_output(store: &mut Store<'_>, completion: &Value) {
    let owner = store.stamp();
    let workflow = completion["command"]["arguments"]["workflow_id"]
        .as_str()
        .unwrap();
    let producer = completion["command"]["command_id"].as_str().unwrap();
    for name in ["result", "other"] {
        assert_eq!(completion["outputs"][name]["presence"], "PRESENT");
        assert_eq!(
            completion["outputs"][name]["result"]["payload"]["codec"],
            "file"
        );
    }
    let initial = workflows::initial(&store.connection, store.profile, workflow)
        .unwrap()
        .unwrap();
    let role = &initial["declared_expansions"]["templates"]["down"];
    assert_eq!(role["producer_command_id"], producer);
    let discovery = role["discovery_intent"].as_str().unwrap();
    let before = image(&store.connection);
    let wrong = store
        .prepare_keyed_discovery(producer, "result", &["label".into()])
        .unwrap();
    assert_eq!(
        store
            .publish_keyed_discovery(&owner, discovery, wrong)
            .err(),
        Some(Error("DECLARED_EXPANSION_SOURCE_MISMATCH"))
    );
    assert_eq!(image(&store.connection), before);
    let right = store
        .prepare_keyed_discovery(producer, "other", &["label".into()])
        .unwrap();
    store
        .publish_keyed_discovery(&owner, discovery, right)
        .unwrap();
    assert!(store.keyed_discovery(discovery).unwrap().is_some());
}

fn check_canceled_candidate(store: &mut Store<'_>, completion: &Value) {
    let owner = store.stamp();
    let workflow = completion["command"]["arguments"]["workflow_id"]
        .as_str()
        .unwrap();
    let producer = completion["command"]["command_id"].as_str().unwrap();
    let initial = workflows::initial(&store.connection, store.profile, workflow)
        .unwrap()
        .unwrap();
    let roles = &initial["declared_expansions"];
    let discovery = roles["templates"]["down"]["discovery_intent"]
        .as_str()
        .unwrap();
    let prepared = store
        .prepare_keyed_discovery(producer, "result", &["label".into()])
        .unwrap();
    store
        .publish_keyed_discovery(&owner, discovery, prepared)
        .unwrap();
    let candidate = store
        .prepare_workflow_keyed_expansions(
            workflow,
            &[KeyedExpansionRequest {
                template_path: "down",
                discovery_intent: discovery,
            }],
        )
        .unwrap();
    let cut = candidate.expansions()[0].read_cut();
    store
        .cancel_unstarted_workflow_task(&owner, workflow, "down")
        .unwrap();
    assert!(publication::cut(&store.connection).unwrap() > cut);
    let before = image(&store.connection);
    assert_eq!(
        store
            .seal_workflow_keyed_expansions(
                &owner,
                roles["seal_intent"].as_str().unwrap(),
                candidate
            )
            .err(),
        Some(Error("WORKFLOW_TASK_CANCELED"))
    );
    assert_eq!(image(&store.connection), before);
    assert_eq!(
        store.activate_declared_keyed_expansions(workflow),
        Ok(false)
    );
    assert_eq!(image(&store.connection), before);
    let outcome = store.finish_workflow(workflow).unwrap();
    assert_eq!(outcome["execution"], "FAILED");
    assert!(outcome["canceled_tasks"].get("down").is_some());
    assert!(outcome["tasks"].get("down").is_none());
    let source = store.finish_source_command(&event("command", 230)).unwrap();
    assert_eq!(source["workflow"]["execution"], "FAILED");
}
