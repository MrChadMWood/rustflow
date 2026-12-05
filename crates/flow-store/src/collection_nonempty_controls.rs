//! Real native child grants/completions; process observations are synthetic.
use super::*;

/// The ordinary grant sequence used by discovery_controls::child_membership_controls,
/// followed by the existing scalar-completion path in genuine_fixture_configured.
/// No completion/family/Result rows are installed by SQL in this positive helper.
fn complete_child(
    store: &mut Store<'_>,
    workflow: &str,
    discovery: &str,
    seal_intent: &str,
    ordinal: u64,
    value: Value,
) -> Value {
    let owner = store.stamp();
    let number = 270 + ordinal as usize * 10;
    let allocation = store
        .allocate_workflow_expansion_child(
            &owner,
            ExpansionChildRequest {
                workflow_id: workflow,
                seal_intent,
                template_path: "down",
                ordinal,
                command_id: &event("command", number),
            },
        )
        .unwrap();
    let prepared = store
        .prepare_workflow_keyed_expansion(workflow, "down", discovery)
        .unwrap();
    let mut command = prepared.template_command().clone();
    command["command_id"] = allocation["child"]["command_id"].clone();
    command["arguments"]["task_path"] = allocation["child"]["task"]["path"].clone();
    let seal = store.workflow_expansion_seal(seal_intent).unwrap().unwrap();
    let bytes: Vec<u8> = store
        .connection
        .query_row(
            "SELECT canonical_body FROM records WHERE record_id=?1",
            [seal["record"]["payload"]["environment_id"]
                .as_str()
                .unwrap()],
            |row| row.get(0),
        )
        .unwrap();
    let environment = json::parse(&bytes, store.profile.limits).unwrap();
    let reviewed = store
        .review_construction_task(
            &owner,
            &command,
            environment["interpreter_identity"].as_str().unwrap(),
            environment["interpreter_digest"].as_str().unwrap(),
            environment["abi"].as_str().unwrap(),
        )
        .unwrap();
    assert_eq!(reviewed["secret_bindings"], object!({}));
    let binding = Binding {
        channel_id: event("channel", number),
        incarnation: owner.incarnation.clone(),
        owner_generation: owner.generation as u64,
        run_id: seal["record"]["payload"]["workflow"]["run_id"]
            .as_str()
            .unwrap()
            .to_owned(),
        attempt_id: event("attempt", number),
        segment_id: event("segment", number),
        task_path: command["arguments"]["task_path"]
            .as_str()
            .unwrap()
            .to_owned(),
    };
    let spawn = object!({"argv":["/fixture/python","-I","-S","-c","@rustflow:python-worker/1"],
        "cwd":reviewed["execution_cwd"],"environment":{},"bootstrap":{
            "interpreter_digest":environment["interpreter_digest"],
            "source_digest":identity::blob_digest(include_bytes!("../../../python/rustflow_worker/bootstrap.py")),
            "binding":{"channel_id":binding.channel_id,"incarnation":binding.incarnation,
                "owner_generation":binding.owner_generation.to_string(),"run_id":binding.run_id,
                "attempt_id":binding.attempt_id,"segment_id":binding.segment_id,"task_path":binding.task_path},
            "profile_id":store.profile.profile_id}});
    let spawn = store.file_task_spawn_request(&reviewed, spawn).unwrap();
    let admitted = store
        .admit_construction_task(
            &owner,
            AdmissionSpec {
                command: &command,
                selection: Selection {
                    interpreter_identity: environment["interpreter_identity"].as_str().unwrap(),
                    interpreter_digest: environment["interpreter_digest"].as_str().unwrap(),
                    abi: environment["abi"].as_str().unwrap(),
                    profile_id: &store.profile.profile_id,
                },
                binding: &binding,
                launch_intent_id: &event("command", number + 1),
                spawn_request: &spawn,
            },
        )
        .unwrap();
    assert_eq!(
        admitted.receipt()["context"]["task_path"],
        binding.task_path
    );
    assert!(admitted.receipt()["context"]["expansion_membership"].is_object());
    let launch = store.admitted_task_launch(&admitted, &spawn).unwrap();
    let process = object!({"pid":number.to_string(),"start_ticks":"567","boot_id":"fixture-boot",
        "containment":"fixture-namespace","channel_id":binding.channel_id});
    store
        .register_admitted_process(&admitted, &launch, &process)
        .unwrap();
    drop(store.permit_launch(&launch).unwrap());
    store
        .task_execution_permit(&admitted)
        .unwrap()
        .authorize(&binding, &process)
        .unwrap();
    let proposal = super::super::completion(&binding, value, store.profile);
    let exit = store
        .record_launch_exit(&launch, &process, Some(0), None)
        .unwrap();
    let completed = store
        .commit_task_completion(&admitted, &proposal, &exit)
        .unwrap();
    assert_eq!(completed["execution"], "SUCCEEDED");
    assert_eq!(completed["required_outputs"], "COMPLETE");
    assert_eq!(completed["resources_released"], true);
    assert_eq!(completed["shutdown"], "QUIESCENT");
    assert_eq!(
        completed["command"]["command_id"],
        allocation["child"]["command_id"]
    );
    assert_eq!(store.task_completion(&command).unwrap().unwrap(), completed);
    completed
}

pub(super) fn check(
    store: &mut Store<'_>,
    producer_completion: &Value,
    discovery: &str,
    seal_intent: &str,
    same_value: bool,
) {
    let workflow = producer_completion["command"]["arguments"]["workflow_id"]
        .as_str()
        .unwrap();
    let owner = store.stamp();
    let mut receipts = Vec::new();
    for ordinal in 0..2 {
        // Keep the final collection map larger than the genuine fixed file-input
        // descriptors too, so its one-short inline ceiling does not fail while
        // reauthenticating an unrelated earlier producer binding.
        let text = if ordinal == 0 || same_value {
            "first-native-payload"
        } else {
            "last-native-payload"
        };
        let value = object!({"tag":"text","value":text.repeat(32)});
        receipts.push(complete_child(
            store,
            workflow,
            discovery,
            seal_intent,
            ordinal,
            value,
        ));
        if ordinal == 0 {
            let before = image(&store.connection);
            assert_eq!(
                store
                    .finish_workflow_expansion_family(&owner, workflow, "down")
                    .err(),
                Some(Error("WORKFLOW_INCOMPLETE"))
            );
            assert_eq!(image(&store.connection), before);
        }
    }
    assert_ne!(
        receipts[0]["command"]["command_id"],
        receipts[1]["command"]["command_id"]
    );
    let result = |ordinal: usize| &receipts[ordinal]["outputs"]["result"]["result"];
    if same_value {
        // Content identity is deliberately insufficient to establish producer
        // membership: two genuinely completed commands share this Result ID.
        assert_eq!(result(0)["record_id"], result(1)["record_id"]);
    } else {
        assert_ne!(result(0)["record_id"], result(1)["record_id"]);
    }
    let family = store
        .finish_workflow_expansion_family(&owner, workflow, "down")
        .unwrap();
    super::super::discovery_controls::assert_family_workspace_cut(store, &family);
    assert_eq!(family["candidate_count"], "2");
    assert_eq!(family["execution"], "SUCCEEDED");
    assert_eq!(family["children"].as_array().unwrap().len(), 2);
    assert_eq!(
        family["outputs"]["result"]["collection"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    let mut items = Vec::new();
    for (ordinal, key) in ["zeta", "alpha"].into_iter().enumerate() {
        let member = &family["children"][ordinal];
        let row = &family["outputs"]["result"]["collection"][ordinal];
        assert_eq!(member["key"], key);
        assert_eq!(member["ordinal"], ordinal.to_string());
        assert_eq!(
            member["command_id"],
            receipts[ordinal]["command"]["command_id"]
        );
        assert_eq!(
            member["committed_sequence"],
            receipts[ordinal]["committed_sequence"]
        );
        assert_eq!(row["key"], key);
        assert_eq!(row["ordinal"], ordinal.to_string());
        assert_eq!(row["command_id"], member["command_id"]);
        assert_eq!(row["result_id"], result(ordinal)["record_id"]);
        assert_eq!(row["presence"], "PRESENT");
        items.push(object!({"tag":"map","entries":{
            "key":{"tag":"text","value":key},"presence":{"tag":"text","value":"PRESENT"},
            "value":result(ordinal)["payload"]["value"]}}));
    }
    let expected = object!({"tag":"list","items":items});
    let mut command = producer_completion["command"].clone();
    command["command_id"] = event("command", 30).into();
    command["arguments"]["task_path"] = "collector".into();
    command["arguments"]["input_collections"] = object!({});
    let reference = object!({"kind":"WORKFLOW_EXPANSION_COLLECTION:1",
        "producer_command_id":family["command_id"],"output_name":"result",
        "seal_id":family["seal_id"],"family_sequence":family["committed_sequence"],
        "family_digest":identity::blob_digest(&canonical(&family, store.profile).unwrap())});
    for name in ["a", "b"] {
        command["arguments"]["input_collections"][name] = reference.clone();
    }
    let initial = workflows::initial(&store.connection, store.profile, workflow)
        .unwrap()
        .unwrap();
    let definition = &initial["construction"]["definition"];
    let task = flow_model::task_context::select_task(definition, "collector", store.profile.limits)
        .unwrap();
    let cut = family["committed_sequence"]
        .as_str()
        .unwrap()
        .parse::<i64>()
        .unwrap();
    if asset_controls_requested() {
        // Finish the collector's native writes and same-intent corruption
        // probe before unrelated read-only campaigns spend the original
        // owner's invocation lifetime. The family reads below stay pinned to
        // its committed cut, even though the collector has since completed.
        collector_entry_controls(store, &command, &initial);
        asset_controls::check(store, &command, &initial);
    }
    let before = image(&store.connection);
    let header = fs::read(store.root.path("format.json")).unwrap();
    let materialized = data_inputs::materialize(
        &store.connection,
        store.profile,
        &command,
        definition,
        task,
        cut,
        None,
    )
    .unwrap();
    for name in ["a", "b"] {
        assert_eq!(materialized.bindings["entries"][name], expected);
        assert_eq!(materialized.provenance[name].as_object().unwrap().len(), 9);
    }
    assert_eq!(
        data_inputs::provenance(
            &store.connection,
            store.profile,
            &command,
            definition,
            task,
            cut
        )
        .unwrap(),
        materialized.provenance
    );
    assert_eq!(
        data_inputs::verify_materialized(
            &store.connection,
            store.profile,
            &command,
            definition,
            task,
            cut,
            None,
            &materialized.provenance
        )
        .unwrap()
        .bindings,
        materialized.bindings
    );
    assert_eq!(image(&store.connection), before);

    // Internal response filters are built from physical native receipts, not
    // supplied as new admission authority or a public member-query contract.
    let sources: Vec<Value> = receipts
        .iter()
        .map(|receipt| {
            object!({
                "producer_command_id":receipt["command"]["command_id"],
                "task_path":receipt["command"]["arguments"]["task_path"],
                "output_name":"result",
                "result_id":receipt["outputs"]["result"]["result"]["record_id"]
            })
        })
        .collect();
    {
        let inspect = |proof: &Value, source: Option<&Value>| {
            collection_inputs::take_copy_probe();
            collection_inputs::take_preparation_probe();
            let observed = data_inputs::inspect_provenance(
                &store.connection,
                store.profile,
                &command,
                definition,
                task,
                cut,
                proof,
                source,
            );
            // The probe counts collection payload materialization, not the
            // small metadata copies needed to render an observed response.
            assert_eq!(collection_inputs::take_copy_probe(), 0);
            assert_eq!(collection_inputs::take_preparation_probe(), 2);
            assert_eq!(image(&store.connection), before);
            observed
        };
        for (ordinal, source) in sources.iter().enumerate() {
            let mut selected = family["outputs"]["result"]["collection"][ordinal].clone();
            selected["producer_task_path"] =
                receipts[ordinal]["command"]["arguments"]["task_path"].clone();
            selected["producer_attempt_id"] = receipts[ordinal]["attempt_id"].clone();
            selected["producer_run_id"] = receipts[ordinal]["run_id"].clone();
            selected["completion_sequence"] = receipts[ordinal]["committed_sequence"].clone();
            let mut expected_observed = materialized.provenance.clone();
            for name in ["a", "b"] {
                expected_observed[name]["members"] = Value::Array(vec![selected.clone()]);
            }
            let observed = inspect(&materialized.provenance, Some(source)).unwrap();
            // Exact equality preserves every flat family-proof field and all
            // member fields, including ordinal/key/physical command/Result ID.
            assert_eq!(observed, expected_observed);
            for name in ["a", "b"] {
                assert_eq!(observed[name]["members"].as_array().unwrap().len(), 1);
                assert_eq!(observed[name]["members"][0]["ordinal"], ordinal.to_string());
                assert_eq!(
                    observed[name]["members"][0]["key"],
                    ["zeta", "alpha"][ordinal]
                );
                assert_eq!(
                    observed[name]["members"][0]["command_id"],
                    source["producer_command_id"]
                );
                assert_eq!(
                    observed[name]["members"][0]["result_id"],
                    source["result_id"]
                );
            }
        }
        // Even when both native Results are equal, a second command paired
        // with the first task path is neither physical member's source tuple.
        let mut crossed = sources[0].clone();
        crossed["producer_command_id"] = sources[1]["producer_command_id"].clone();
        assert_eq!(
            inspect(&materialized.provenance, Some(&crossed)).unwrap(),
            object!({})
        );
        let mut foreign = sources[0].clone();
        foreign["producer_command_id"] = event("command", 990).into();
        assert!(
            sources
                .iter()
                .all(|source| { source["producer_command_id"] != foreign["producer_command_id"] })
        );
        assert_eq!(
            inspect(&materialized.provenance, Some(&foreign)).unwrap(),
            object!({})
        );
        for field in ["task_path", "output_name", "result_id"] {
            let mut wrong = sources[0].clone();
            wrong[field] = match field {
                "task_path" => sources[1]["task_path"].clone(),
                "output_name" => "not_result".into(),
                _ => format!("result:sha256:{}", "f".repeat(64)).into(),
            };
            assert_ne!(wrong[field], sources[0][field]);
            assert_eq!(
                inspect(&materialized.provenance, Some(&wrong)).unwrap(),
                object!({}),
                "{field}"
            );
        }
        // Missing/null filter fields are internal no-match cases, not native
        // permission validation. Neither may select by Result identity alone.
        for field in [
            "producer_command_id",
            "task_path",
            "output_name",
            "result_id",
        ] {
            let mut missing = sources[0].clone();
            missing.as_object_mut().unwrap().remove(field);
            assert_eq!(
                inspect(&materialized.provenance, Some(&missing)).unwrap(),
                object!({}),
                "missing {field}"
            );
            let mut null = sources[0].clone();
            null[field] = Value::Null;
            assert_eq!(
                inspect(&materialized.provenance, Some(&null)).unwrap(),
                object!({}),
                "null {field}"
            );
        }
        assert_eq!(
            inspect(&materialized.provenance, None).unwrap(),
            object!({})
        );

        // Input a and the native family/member gates have matching positives
        // above. A late retained proof b must still refuse for a matching,
        // unmatched, or absent source: filtering cannot skip proof comparison.
        let mut wrong = materialized.provenance.clone();
        wrong["b"]["family_digest"] = format!("sha256:{}", "0".repeat(64)).into();
        assert_eq!(wrong["a"], materialized.provenance["a"]);
        assert_ne!(wrong["b"], materialized.provenance["b"]);
        for source in [Some(&sources[0]), Some(&foreign), None] {
            assert_eq!(
                inspect(&wrong, source).err(),
                Some(Error("PERMIT_BINDING_MISMATCH"))
            );
        }
    }

    // Warm, genuine native proofs share one inherited operation. Measure the
    // full internal inspection path, including response metadata charges, then
    // replay exactly, one short and at zero without changing any meter/limit.
    for source in [Some(&sources[0]), None] {
        let c = &store.connection;
        let p = store.profile;
        let inspect = || {
            data_inputs::inspect_provenance(
                c,
                p,
                &command,
                definition,
                task,
                cut,
                &materialized.provenance,
                source,
            )
        };
        collection_inputs::take_copy_probe();
        let operation = read_operation::Operation::begin(c, p, Instant::now()).unwrap();
        inspect().unwrap();
        let available = read_operation::remaining_work(c);
        let observed = inspect().unwrap();
        let work = available - read_operation::remaining_work(c);
        assert!(work > 0);
        operation.finish(c, Ok(())).unwrap();
        for allowance in [work, work - 1, 0] {
            let operation = read_operation::Operation::begin(c, p, Instant::now()).unwrap();
            inspect().unwrap();
            let available = read_operation::remaining_work(c);
            read_operation::step(c, available.checked_sub(allowance).unwrap()).unwrap();
            let response = inspect();
            if allowance == work {
                assert_eq!(read_operation::remaining_work(c), 0);
                assert_eq!(operation.finish(c, response).unwrap(), observed);
            } else {
                assert_eq!(response.err(), Some(Error("RESOURCE_LIMIT")));
                assert_eq!(inspect().err(), Some(Error("RESOURCE_LIMIT")));
                assert_eq!(operation.finish(c, Ok(())), Err(Error("RESOURCE_LIMIT")));
            }
            assert_eq!(collection_inputs::take_copy_probe(), 0);
            assert_eq!(image(c), before);
        }
    }

    // Both collections contain actual reconstructed child payloads. Each one
    // fits under both allowances; only the complete two-collection map is short.
    let exact = canonical(&materialized.bindings, store.profile)
        .unwrap()
        .len();
    assert!(exact <= store.profile.limit("inline_value_bytes").unwrap());
    assert!(canonical(&expected, store.profile).unwrap().len() < exact - 1);
    for allowance in [exact, exact - 1] {
        let mut bounded = store.profile.clone();
        bounded.payload["limits"]["inline_value_bytes"] = allowance.to_string().into();
        // Prove both candidates independently authenticate and fit before the
        // combined-input preflight; proof-only resolution must not copy payloads.
        collection_inputs::take_copy_probe();
        let operation =
            read_operation::Operation::begin(&store.connection, &bounded, Instant::now()).unwrap();
        for name in ["a", "b"] {
            let resolved = collection_inputs::prepare(
                &store.connection,
                &bounded,
                &command,
                definition,
                name,
                &task["bindings"][name],
                &command["arguments"]["input_collections"][name],
                cut,
            )
            .unwrap()
            .materialize(&store.connection, false)
            .unwrap();
            assert!(resolved.value.is_none());
            assert!(resolved.bytes <= allowance);
        }
        operation.finish(&store.connection, Ok(())).unwrap();
        assert_eq!(collection_inputs::take_copy_probe(), 0);
        collection_inputs::take_preparation_probe();
        let resolved = data_inputs::materialize(
            &store.connection,
            &bounded,
            &command,
            definition,
            task,
            cut,
            None,
        );
        if allowance == exact {
            assert_eq!(resolved.unwrap().bindings, materialized.bindings);
            assert_eq!(collection_inputs::take_copy_probe(), 2);
        } else {
            assert_eq!(resolved.err().map(|e| e.0), Some("RESOURCE_LIMIT"));
            assert_eq!(collection_inputs::take_copy_probe(), 0);
        }
        // Each input authenticates once across preparation + whole-map
        // admission + consuming materialization, including aggregate refusal.
        assert_eq!(collection_inputs::take_preparation_probe(), 2);
        let verified = data_inputs::verify_materialized(
            &store.connection,
            &bounded,
            &command,
            definition,
            task,
            cut,
            None,
            &materialized.provenance,
        );
        if allowance == exact {
            assert_eq!(verified.unwrap().bindings, materialized.bindings);
            assert_eq!(collection_inputs::take_copy_probe(), 2);
        } else {
            assert_eq!(verified.err().map(|e| e.0), Some("RESOURCE_LIMIT"));
            assert_eq!(collection_inputs::take_copy_probe(), 0);
        }
        assert_eq!(collection_inputs::take_preparation_probe(), 2);
        assert_eq!(image(&store.connection), before);
    }

    // A caller's previous review is not authority: private native preparation
    // must compare even the last supplied proof before copying any payload.
    let mut wrong_provenance = materialized.provenance.clone();
    assert!(wrong_provenance["b"].get("family_digest").is_some());
    wrong_provenance["b"]["family_digest"] = format!("sha256:{}", "0".repeat(64)).into();
    collection_inputs::take_copy_probe();
    assert_eq!(
        data_inputs::verify_materialized(
            &store.connection,
            store.profile,
            &command,
            definition,
            task,
            cut,
            None,
            &wrong_provenance,
        )
        .err(),
        Some(Error("PERMIT_BINDING_MISMATCH"))
    );
    assert_eq!(collection_inputs::take_copy_probe(), 0);
    assert_eq!(image(&store.connection), before);

    // Coherently rehash all retained outer representations and the supplied
    // reference. Native reconstruction, not hash disagreement, must refuse.
    for damage in ["last_member", "last_result", "last_presence"] {
        store
            .connection
            .execute_batch("SAVEPOINT collection_nonempty_damage")
            .unwrap();
        let mut forged = family.clone();
        match damage {
            "last_member" => {
                for field in ["command_id", "request_digest", "committed_sequence"] {
                    forged["children"][1][field] = family["children"][0][field].clone();
                }
                forged["outputs"]["result"]["collection"][1]["command_id"] =
                    receipts[0]["command"]["command_id"].clone();
                forged["outputs"]["result"]["collection"][1]["result_id"] =
                    result(0)["record_id"].clone();
                // With same_value=true the genuine Result ID is unchanged.
            }
            "last_result" => {
                forged["outputs"]["result"]["collection"][1]["result_id"] =
                    producer_completion["outputs"]["result"]["result"]["record_id"].clone();
            }
            _ => {
                forged["outputs"]["result"]["collection"][1]["presence"] = "ABSENT".into();
                forged["outputs"]["result"]["collection"][1]["result_id"] = Value::Null;
            }
        }
        let bytes = canonical(&forged, store.profile).unwrap();
        let digest = identity::blob_digest(&bytes);
        assert_eq!(store.connection.execute("UPDATE facts SET canonical_body=?1,body_digest=?2 WHERE kind=?3 AND entity_id=?4",
            params![&bytes, &digest, expansion_families::KIND, family["command_id"].as_str().unwrap()]).unwrap(), 1);
        assert_eq!(store.connection.execute("UPDATE read_projection_versions SET body=?1,body_digest=?2 WHERE projection_name='workflow-expansion-family' AND entity_key=?3",
            params![&bytes, &digest, family["command_id"].as_str().unwrap()]).unwrap(), 1);
        let mut wrong = command.clone();
        for name in ["a", "b"] {
            wrong["arguments"]["input_collections"][name]["family_digest"] = digest.clone().into();
        }
        let corrupt = image(&store.connection);
        collection_inputs::take_copy_probe();
        assert_eq!(
            data_inputs::materialize(
                &store.connection,
                store.profile,
                &wrong,
                definition,
                task,
                cut,
                None
            )
            .err()
            .map(|e| e.0),
            Some("CORRUPT_STORE"),
            "{damage}"
        );
        assert_eq!(collection_inputs::take_copy_probe(), 0);
        assert_eq!(
            data_inputs::provenance(
                &store.connection,
                store.profile,
                &wrong,
                definition,
                task,
                cut
            )
            .err()
            .map(|e| e.0),
            Some("CORRUPT_STORE"),
            "{damage}"
        );
        assert_eq!(
            data_inputs::verify_materialized(
                &store.connection,
                store.profile,
                &wrong,
                definition,
                task,
                cut,
                None,
                &materialized.provenance
            )
            .err()
            .map(|e| e.0),
            Some("CORRUPT_STORE"),
            "{damage}"
        );
        // Source selection cannot hide a damaged later native family member.
        // The rehashed references above pass the outer digest gate first.
        for source in [Some(&sources[0]), None] {
            assert_eq!(
                data_inputs::inspect_provenance(
                    &store.connection,
                    store.profile,
                    &wrong,
                    definition,
                    task,
                    cut,
                    &materialized.provenance,
                    source,
                )
                .err(),
                Some(Error("CORRUPT_STORE")),
                "{damage}"
            );
            assert_eq!(collection_inputs::take_copy_probe(), 0);
        }
        assert_eq!(image(&store.connection), corrupt);
        store
            .connection
            .execute_batch(
                "ROLLBACK TO collection_nonempty_damage; RELEASE collection_nonempty_damage",
            )
            .unwrap();
        assert_eq!(image(&store.connection), before);
    }
    assert_eq!(fs::read(store.root.path("format.json")).unwrap(), header);
    if !asset_controls_requested() {
        collector_entry_controls(store, &command, &initial);
    }
}

fn collector_entry_controls(store: &mut Store<'_>, command: &Value, initial: &WorkflowInitialView) {
    let owner = store.stamp();
    let environment_id = initial["construction"]["bindings"]["environment_id"]
        .as_str()
        .unwrap();
    let bytes: Vec<u8> = store
        .connection
        .query_row(
            "SELECT canonical_body FROM records WHERE record_id=?1",
            [environment_id],
            |row| row.get(0),
        )
        .unwrap();
    let environment = json::parse(&bytes, store.profile.limits).unwrap();
    let review = |store: &Store<'_>, command: &Value| {
        store.review_construction_task(
            &owner,
            command,
            environment["interpreter_identity"].as_str().unwrap(),
            environment["interpreter_digest"].as_str().unwrap(),
            environment["abi"].as_str().unwrap(),
        )
    };
    let reviewed = review(store, command).unwrap();
    let binding = Binding {
        channel_id: event("channel", 400),
        incarnation: owner.incarnation.clone(),
        owner_generation: owner.generation as u64,
        run_id: initial["records"]["run"]["record_id"]
            .as_str()
            .unwrap()
            .to_owned(),
        attempt_id: event("attempt", 400),
        segment_id: event("segment", 400),
        task_path: "collector".into(),
    };
    let spawn = object!({"argv":["/fixture/python","-I","-S","-c","@rustflow:python-worker/1"],
        "cwd":reviewed["execution_cwd"],"environment":{},"bootstrap":{
            "interpreter_digest":environment["interpreter_digest"],
            "source_digest":identity::blob_digest(include_bytes!("../../../python/rustflow_worker/bootstrap.py")),
            "binding":{"channel_id":binding.channel_id,"incarnation":binding.incarnation,
                "owner_generation":binding.owner_generation.to_string(),"run_id":binding.run_id,
                "attempt_id":binding.attempt_id,"segment_id":binding.segment_id,"task_path":binding.task_path},
            "profile_id":store.profile.profile_id}});
    let spawn = store.file_task_spawn_request(&reviewed, spawn).unwrap();
    let mut wrong = command.clone();
    wrong["arguments"]["input_collections"]["b"]["family_digest"] =
        format!("sha256:{}", "f".repeat(64)).into();
    let before = image(&store.connection);
    collection_inputs::take_copy_probe();
    assert_eq!(
        review(store, &wrong).err(),
        Some(Error("INPUT_COLLECTION_MISMATCH"))
    );
    assert_eq!(collection_inputs::take_copy_probe(), 0);
    assert_eq!(image(&store.connection), before);
    let admission = store.admit_construction_task(
        &owner,
        AdmissionSpec {
            command: &wrong,
            selection: Selection {
                interpreter_identity: environment["interpreter_identity"].as_str().unwrap(),
                interpreter_digest: environment["interpreter_digest"].as_str().unwrap(),
                abi: environment["abi"].as_str().unwrap(),
                profile_id: &store.profile.profile_id,
            },
            binding: &binding,
            launch_intent_id: &event("command", 401),
            spawn_request: &spawn,
        },
    );
    assert_eq!(admission.err(), Some(Error("INPUT_COLLECTION_MISMATCH")));
    assert_eq!(collection_inputs::take_copy_probe(), 0);
    assert_eq!(image(&store.connection), before);
    assert_eq!(review(store, command).unwrap(), reviewed);
    assert_eq!(image(&store.connection), before);
}
