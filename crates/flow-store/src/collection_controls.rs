//! Native construction/admission/file-completion/discovery/seal controls.
//! Process observations remain controller-synthetic; no Python execution claim.
use super::cancellation_controls::image;
use super::*;
use std::cell::Cell;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Case {
    ClosedEmpty,
    ClosedTwo { same_value: bool },
    LateScalar,
    FileOutput,
}

#[path = "collection_nonempty_controls.rs"]
mod nonempty;

#[path = "collection_asset_controls.rs"]
mod asset_controls;

pub(super) fn asset_controls_requested() -> bool {
    asset_controls::requested()
}

thread_local! {
    static CASE: Cell<Option<Case>> = const { Cell::new(None) };
}

pub(super) fn requested() -> bool {
    CASE.with(|case| case.get().is_some())
}

fn fixture(case: Case, rows: &'static [u8]) {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            CASE.with(|case| case.set(None));
        }
    }
    CASE.with(|current| assert!(current.replace(Some(case)).is_none()));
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
        discovery_inputs: &[],
    });
}

#[test]
fn direct_allocator_rejects_late_scalar_and_file_collection_without_mutation() {
    for case in [Case::LateScalar, Case::FileOutput] {
        fixture(case, b"{\"key\":\"a\",\"inputs\":{}}\n");
    }
}

#[test]
fn empty_family_finish_still_preflights_scalar_edges_and_output_codec() {
    for case in [Case::LateScalar, Case::FileOutput] {
        fixture(case, b"");
    }
}

#[test]
fn closed_empty_family_authenticates_data_and_retained_provenance() {
    fixture(Case::ClosedEmpty, b"");
}

#[test]
fn closed_nonempty_family_authenticates_members_before_payload_copy() {
    for same_value in [false, true] {
        fixture(
            Case::ClosedTwo { same_value },
            b"{\"key\":\"zeta\",\"inputs\":{}}\n{\"key\":\"alpha\",\"inputs\":{}}\n",
        );
    }
}

pub(super) fn target(command: &mut Value) {
    if requested() {
        command["arguments"]["targets"] =
            object!([{"task_path":"collector","output_name":"result"}]);
    }
}

pub(super) fn definition(definition: &mut Value, p: &OperationalProfile) {
    let Some(case) = CASE.with(Cell::get) else {
        return;
    };
    // Reuse the ordinary unused task declaration, not a second fixture builder.
    let mut collector = definition["payload"]["tasks"][1].clone();
    collector["path"] = "collector".into();
    collector["bindings"] = object!({
        "a":{"kind":"collection","task_path":"down","output_name":"result"},
        "b":{"kind":"collection","task_path":"down","output_name":"result"},
        "literal":{"kind":"literal","value":{"tag":"text","value":"other-input"}}
    });
    let edges = definition["payload"]["edges"].as_array_mut().unwrap();
    for name in ["a", "b"] {
        edges.push(
            object!({"from_task":"down","to_task":"collector","kind":"DATA",
            "output_name":"result","input_name":name}),
        );
    }
    if matches!(case, Case::LateScalar | Case::FileOutput) {
        collector["bindings"]["z"] = if case == Case::LateScalar {
            object!({"kind":"output","task_path":"down","output_name":"result"})
        } else {
            object!({"kind":"collection","task_path":"down","output_name":"file_result"})
        };
        // Valid JSON collection edges precede the unsupported scalar/file edge.
        edges.push(
            object!({"from_task":"down","to_task":"collector","kind":"DATA",
            "output_name":if case == Case::LateScalar {"result"} else {"file_result"},"input_name":"z"}),
        );
    }
    definition["payload"]["tasks"]
        .as_array_mut()
        .unwrap()
        .push(collector);
    if case == Case::FileOutput {
        definition["payload"]["tasks"][0]["resources"]["staging_bytes"] = "4096".into();
        definition["payload"]["tasks"][0]["outputs"]
            .as_array_mut()
            .unwrap()
            .push(
                object!({"name":"file_result","optional":false,"codec":"file",
                "codec_version":"1","schema_id":null,"managed":true}),
            );
    }
    if matches!(case, Case::ClosedTwo { .. }) {
        // This positive is ordinary noncredentialed JSON completion. Do not
        // bypass restrictive policy on the legacy fixture's dummy secret.
        definition["payload"]["tasks"][0]["bindings"]
            .as_object_mut()
            .unwrap()
            .remove("private_ref");
    }
    definition["record_id"] = identity::content_id("definition", &definition["payload"], p.limits)
        .unwrap()
        .into();
}

pub(super) fn check(store: &mut Store<'_>, completion: &Value, inputs: &[String]) {
    let case = CASE.with(Cell::get).unwrap();
    let owner = store.stamp();
    let workflow = completion["command"]["arguments"]["workflow_id"]
        .as_str()
        .unwrap();
    let producer = completion["command"]["command_id"].as_str().unwrap();
    let discovery = event("command", 241);
    let prepared = store
        .prepare_keyed_discovery(producer, "result", inputs)
        .unwrap();
    let rows = prepared.summary().rows;
    store
        .publish_keyed_discovery(&owner, &discovery, prepared)
        .unwrap();
    let prepared = store
        .prepare_workflow_keyed_expansions(
            workflow,
            &[KeyedExpansionRequest {
                template_path: "down",
                discovery_intent: &discovery,
            }],
        )
        .unwrap();
    let seal_intent = event("command", 250);
    store
        .seal_workflow_keyed_expansions(&owner, &seal_intent, prepared)
        .unwrap();
    if let Case::ClosedTwo { same_value } = case {
        assert_eq!(rows, 2);
        nonempty::check(store, completion, &discovery, &seal_intent, same_value);
        return;
    }
    let before = image(&store.connection);
    let header = fs::read(store.root.path("format.json")).unwrap();
    if case != Case::ClosedEmpty {
        let expected = if case == Case::LateScalar {
            "UNSUPPORTED_EXPANSION_CHILD_JOIN"
        } else {
            "UNSUPPORTED_COLLECTION_OUTPUT"
        };
        if rows > 0 {
            assert_eq!(
                store
                    .allocate_workflow_expansion_child(
                        &owner,
                        ExpansionChildRequest {
                            workflow_id: workflow,
                            seal_intent: &seal_intent,
                            template_path: "down",
                            ordinal: 0,
                            command_id: &event("command", 270),
                        }
                    )
                    .err(),
                Some(Error(expected))
            );
        } else {
            assert_eq!(
                store
                    .finish_workflow_expansion_family(&owner, workflow, "down")
                    .err(),
                Some(Error(expected))
            );
        }
        assert_eq!(image(&store.connection), before);
        assert_eq!(fs::read(store.root.path("format.json")).unwrap(), header);
        return;
    }
    assert_eq!(rows, 0);
    let family = store
        .finish_workflow_expansion_family(&owner, workflow, "down")
        .unwrap();
    super::discovery_controls::assert_family_workspace_cut(store, &family);
    assert_eq!(family["candidate_count"], "0");
    assert_eq!(family["children"], object!([]));
    let mut command = completion["command"].clone();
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
    let before = image(&store.connection);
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
        assert_eq!(
            materialized.bindings["entries"][name],
            object!({"tag":"list","items":[]})
        );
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

    // Actual whole-map pipeline and reached collection-copy branch. This fixture
    // has real observed-empty families: it proves ordering before list ownership,
    // not nonempty child payload copy/Result reconstruction.
    let exact = canonical(&materialized.bindings, store.profile)
        .unwrap()
        .len();
    assert!(
        exact
            > canonical(&materialized.bindings["entries"]["a"], store.profile)
                .unwrap()
                .len()
    );
    for allowance in [exact, exact - 1] {
        let mut bounded = store.profile.clone();
        bounded.payload["limits"]["inline_value_bytes"] = allowance.to_string().into();
        collection_inputs::take_copy_probe();
        let result = data_inputs::materialize(
            &store.connection,
            &bounded,
            &command,
            definition,
            task,
            cut,
            None,
        );
        if allowance == exact {
            assert_eq!(result.unwrap().bindings, materialized.bindings);
            assert_eq!(collection_inputs::take_copy_probe(), 2);
        } else {
            assert_eq!(result.err().map(|e| e.0), Some("RESOURCE_LIMIT"));
            assert_eq!(collection_inputs::take_copy_probe(), 0);
        }
        assert_eq!(image(&store.connection), before);
    }

    let warm_cost = {
        let operation =
            read_operation::Operation::begin(&store.connection, store.profile, Instant::now())
                .unwrap();
        data_inputs::materialize(
            &store.connection,
            store.profile,
            &command,
            definition,
            task,
            cut,
            None,
        )
        .unwrap();
        let start = read_operation::remaining_work(&store.connection);
        data_inputs::materialize(
            &store.connection,
            store.profile,
            &command,
            definition,
            task,
            cut,
            None,
        )
        .unwrap();
        let cost = start - read_operation::remaining_work(&store.connection);
        operation.finish(&store.connection, Ok(())).unwrap();
        cost
    };
    assert!(warm_cost > 1);
    let probe = |available| {
        let operation =
            read_operation::Operation::begin(&store.connection, store.profile, Instant::now())
                .unwrap();
        data_inputs::materialize(
            &store.connection,
            store.profile,
            &command,
            definition,
            task,
            cut,
            None,
        )
        .unwrap();
        let left = read_operation::remaining_work(&store.connection);
        read_operation::step(&store.connection, left - available - 1).unwrap();
        let result = data_inputs::materialize(
            &store.connection,
            store.profile,
            &command,
            definition,
            task,
            cut,
            None,
        );
        let result = operation
            .finish(&store.connection, result)
            .map(|value| value.bindings);
        assert_eq!(image(&store.connection), before);
        result
    };
    // Retained proof admission can make a later call cheaper than the second
    // warm call. Find the actual full-pipeline boundary in identical fresh outer
    // operations, rather than label that earlier measured cost "exact".
    let (mut low, mut high) = (0, warm_cost);
    while low < high {
        let middle = low + (high - low) / 2;
        match probe(middle) {
            Ok(value) => {
                assert_eq!(value, materialized.bindings);
                high = middle;
            }
            Err(Error("RESOURCE_LIMIT")) => low = middle + 1,
            other => panic!("unexpected collection work probe: {other:?}"),
        }
    }
    let exact_work = low;
    assert!(exact_work > 1);
    for available in [0, exact_work - 1, exact_work] {
        if available == exact_work {
            assert_eq!(probe(available).unwrap(), materialized.bindings);
        } else {
            assert_eq!(probe(available).err().map(|e| e.0), Some("RESOURCE_LIMIT"));
        }
    }
    eprintln!("collection_empty_pipeline_exact_work={exact_work} exact_inline_bytes={exact}");
    let operation =
        read_operation::Operation::begin(&store.connection, store.profile, Instant::now()).unwrap();
    // Deterministic inherited-reader expiry, not a physical process timer claim.
    read_operation::expire_after_native_phase(&store.connection, 1);
    assert_eq!(
        read_operation::native_phase(&store.connection, || Ok(())),
        Err(Error("ARTIFACT_DEADLINE"))
    );
    collection_inputs::take_copy_probe();
    let expired = data_inputs::materialize(
        &store.connection,
        store.profile,
        &command,
        definition,
        task,
        cut,
        None,
    );
    assert_eq!(
        operation
            .finish(&store.connection, expired)
            .err()
            .map(|e| e.0),
        Some("ARTIFACT_DEADLINE")
    );
    assert_eq!(collection_inputs::take_copy_probe(), 0);
    assert_eq!(image(&store.connection), before);

    for (field, replacement, expected) in [
        (
            "family_sequence",
            (cut + 1).to_string(),
            "INPUT_COLLECTION_NOT_COMMITTED",
        ),
        (
            "seal_id",
            format!("expansion:sha256:{}", "0".repeat(64)),
            "INPUT_COLLECTION_NOT_COMMITTED",
        ),
        (
            "producer_command_id",
            event("command", 99),
            "INPUT_COLLECTION_SCOPE_MISMATCH",
        ),
        (
            "output_name",
            "other".to_owned(),
            "INPUT_COLLECTION_SCOPE_MISMATCH",
        ),
        (
            "family_digest",
            format!("sha256:{}", "0".repeat(64)),
            "INPUT_COLLECTION_MISMATCH",
        ),
    ] {
        let mut wrong = command.clone();
        wrong["arguments"]["input_collections"]["b"][field] = replacement.into();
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
            Some(expected),
            "{field}"
        );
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
            Some(expected),
            "{field}"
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
            Some(expected),
            "{field}"
        );
        assert_eq!(image(&store.connection), before);
    }
    assert_eq!(
        data_inputs::materialize(
            &store.connection,
            store.profile,
            &command,
            definition,
            task,
            cut - 1,
            None
        )
        .err()
        .map(|e| e.0),
        Some("INPUT_COLLECTION_NOT_COMMITTED")
    );
    assert_eq!(image(&store.connection), before);
    assert_eq!(
        data_inputs::provenance(
            &store.connection,
            store.profile,
            &command,
            definition,
            task,
            cut - 1
        )
        .err()
        .map(|e| e.0),
        Some("INPUT_COLLECTION_NOT_COMMITTED")
    );
    assert_eq!(
        data_inputs::verify_materialized(
            &store.connection,
            store.profile,
            &command,
            definition,
            task,
            cut - 1,
            None,
            &materialized.provenance
        )
        .err()
        .map(|e| e.0),
        Some("INPUT_COLLECTION_NOT_COMMITTED")
    );
    assert_eq!(image(&store.connection), before);

    for damage in [
        "remove_binding",
        "remove_field",
        "substitute",
        "extra_field",
    ] {
        let mut retained = materialized.provenance.clone();
        match damage {
            "remove_binding" => {
                retained.as_object_mut().unwrap().remove("b");
            }
            "remove_field" => {
                retained["b"].as_object_mut().unwrap().remove("seal_id");
            }
            "substitute" => {
                retained["b"]["family_digest"] = format!("sha256:{}", "0".repeat(64)).into();
            }
            _ => {
                retained["b"]["extra"] = "not-authority".into();
            }
        }
        assert_eq!(
            data_inputs::verify_materialized(
                &store.connection,
                store.profile,
                &command,
                definition,
                task,
                cut,
                None,
                &retained
            )
            .err()
            .map(|e| e.0),
            Some("PERMIT_BINDING_MISMATCH"),
            "{damage}"
        );
        assert_eq!(
            data_inputs::inspect_provenance(
                &store.connection,
                store.profile,
                &command,
                definition,
                task,
                cut,
                &retained,
                None
            )
            .err()
            .map(|e| e.0),
            Some("PERMIT_BINDING_MISMATCH"),
            "{damage}"
        );
        assert_eq!(image(&store.connection), before);
    }

    // Canonical fact, projection and supplied reference all agree after damage.
    // Only reconstruction from the genuine seal may establish family authority.
    for damage in ["membership", "output_projection"] {
        store
            .connection
            .execute_batch("SAVEPOINT collection_family_damage")
            .unwrap();
        let mut forged = family.clone();
        if damage == "membership" {
            forged["candidate_count"] = "1".into();
        } else {
            forged["outputs"]["result"]["collection"] = object!([{"ordinal":"0","key":"forged",
                "command_id":event("command", 99),"presence":"ABSENT","result_id":null}]);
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
        assert_eq!(image(&store.connection), corrupt);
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
        assert_eq!(image(&store.connection), corrupt);
        store
            .connection
            .execute_batch("ROLLBACK TO collection_family_damage; RELEASE collection_family_damage")
            .unwrap();
        assert_eq!(image(&store.connection), before);
    }
    assert_eq!(fs::read(store.root.path("format.json")).unwrap(), header);
    if asset_controls_requested() {
        asset_controls::check(store, &command, &initial);
    }
}
