use flow_model::{Error, expansion_template::KeyedTemplate, identity, profile};
use serde_json::{Value, json};

fn fixture() -> (profile::OperationalProfile, Value) {
    let p = profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    let id = |domain| format!("{domain}:sha256:{}", "1".repeat(64));
    let payload = json!({"dag_id":"mapped","tasks":[{
        "path":"work","implementation":{"kind":"python","module":"tasks","qualname":"work.__wrapped__","source_identity":id("fingerprint"),"environment_id":id("environment")},
        "bindings":{"chunk":{"kind":"literal","value":{"tag":"null"}},"fixed":{"kind":"literal","value":{"tag":"text","value":"constant"}}},
        "outputs":[{"name":"result","optional":false,"codec":"json","codec_version":"1","schema_id":null,"managed":true}],
        "control_rule":"all_success","effect_contract":{"kind":"OPAQUE","adapter_id":null,"scope_id":null,"dedup_contract_id":null},
        "dependency_contract":{"mode":"OPAQUE_NONCACHEABLE","code_ids":[id("fingerprint")],"environment_id":id("environment"),"context_fields":[],"scope_observation_ids":[]},
        "configuration":{"tag":"map","entries":{}},"execution_policy_id":id("policy"),
        "resources":{"workers":"1","cpu_units":"1","memory_bytes":"1024","staging_bytes":"0","log_bytes":"0","external":{}},
        "mapping_id":null,"partition_policy_id":null,"branch_contract_id":null,"continuation_contract_id":null,"required_validator_ids":[]}],
        "edges":[],"component_lock_ids":[],"construction_observation_ids":[],"parameters":{"tag":"map","entries":{}},
        "schedule_id":null,"partition_policy_ids":[],"required_outputs":[],"operational_policy_id":id("policy")});
    let record = json!({"schema_version":1,"record_type":"definition","record_id":identity::content_id("definition",&payload,p.limits).unwrap(),"payload":payload});
    (p, record)
}

fn declared_fixture() -> (profile::OperationalProfile, Value) {
    let (p, mut definition) = fixture();
    let mut producer = definition["payload"]["tasks"][0].clone();
    producer["path"] = "rows".into();
    producer["bindings"] = json!({});
    producer["outputs"][0]["codec"] = "file".into();
    producer["resources"]["staging_bytes"] = "4096".into();
    definition["payload"]["tasks"]
        .as_array_mut()
        .unwrap()
        .push(producer);
    definition["payload"]["edges"] = json!([{"from_task":"rows","to_task":"work","kind":"CONTROL","output_name":null,"input_name":null}]);
    definition["payload"]["keyed_expansions"] = json!({"format_version":1,"templates":[{"task_path":"work","producer":{"task_path":"rows","output_name":"result"},"input_names":["chunk"]}]});
    reseal(&mut definition, &p);
    (p, definition)
}

fn reseal(definition: &mut Value, p: &profile::OperationalProfile) {
    definition["record_id"] = identity::content_id("definition", &definition["payload"], p.limits)
        .unwrap()
        .into();
}

#[test]
fn declared_keyed_family_reuses_template_validation_without_recursive_graph_validation() {
    let (p, definition) = declared_fixture();
    flow_model::workflow::validate_definition(&definition, &p).unwrap();
    let template = KeyedTemplate::new(&definition, "work", &["chunk".into()], &p).unwrap();
    let row = json!({"key":"one","inputs":{"chunk":{"tag":"int","decimal":"7"}}});
    assert_eq!(
        template.bind_row(&row, &mut |_| Ok(())).unwrap().bindings()["chunk"],
        json!({"kind":"literal","value":{"tag":"int","decimal":"7"}})
    );
    assert!(
        definition["payload"]["tasks"]
            .as_array()
            .unwrap()
            .iter()
            .all(|task| task["mapping_id"].is_null())
    );
}

#[test]
fn declared_keyed_family_rejects_wrong_file_source_slots_and_missing_control_edge() {
    let (p, definition) = declared_fixture();
    for (pointer, replacement, error) in [
        (
            "/payload/tasks/1/outputs/0/codec",
            json!("json"),
            "INVALID_KEYED_EXPANSION_SOURCE",
        ),
        (
            "/payload/tasks/1/outputs/0/optional",
            json!(true),
            "INVALID_KEYED_EXPANSION_SOURCE",
        ),
        (
            "/payload/tasks/0/bindings/chunk",
            json!({"kind":"context","field":"run_id"}),
            "EXPANSION_LITERAL_INPUT_REQUIRED",
        ),
        (
            "/payload/keyed_expansions/templates/0/input_names/0",
            json!("missing"),
            "EXPANSION_LITERAL_INPUT_REQUIRED",
        ),
        (
            "/payload/keyed_expansions/templates/0/producer/output_name",
            json!("missing"),
            "UNKNOWN_OUTPUT_REFERENCE",
        ),
        (
            "/payload/edges",
            json!([]),
            "MISSING_KEYED_EXPANSION_CONTROL_EDGE",
        ),
    ] {
        let mut candidate = definition.clone();
        *candidate.pointer_mut(pointer).unwrap() = replacement;
        reseal(&mut candidate, &p);
        let before = candidate.clone();
        assert_eq!(
            flow_model::workflow::validate_definition(&candidate, &p),
            Err(Error(error)),
            "{pointer}"
        );
        assert_eq!(candidate, before);
    }
}

#[test]
fn declared_keyed_family_rejects_transitive_template_ancestry_not_only_direct_edges() {
    let (p, mut definition) = declared_fixture();
    let mut other = definition["payload"]["tasks"][0].clone();
    other["path"] = "other".into();
    definition["payload"]["tasks"]
        .as_array_mut()
        .unwrap()
        .push(other);
    let mut middle = definition["payload"]["tasks"][0].clone();
    middle["path"] = "middle".into();
    definition["payload"]["tasks"]
        .as_array_mut()
        .unwrap()
        .push(middle);
    definition["payload"]["keyed_expansions"]["templates"].as_array_mut().unwrap().push(json!({"task_path":"other","producer":{"task_path":"rows","output_name":"result"},"input_names":["chunk"]}));
    definition["payload"]["edges"].as_array_mut().unwrap().push(json!({"from_task":"rows","to_task":"other","kind":"CONTROL","output_name":null,"input_name":null}));
    reseal(&mut definition, &p);
    flow_model::workflow::validate_definition(&definition, &p).unwrap();
    for (from, to) in [("work", "middle"), ("middle", "other")] {
        definition["payload"]["edges"].as_array_mut().unwrap().push(json!({"from_task":from,"to_task":to,"kind":"CONTROL","output_name":null,"input_name":null}));
    }
    reseal(&mut definition, &p);
    let before = definition.clone();
    assert_eq!(
        flow_model::workflow::validate_definition(&definition, &p),
        Err(Error("UNSUPPORTED_KEYED_EXPANSION_TOPOLOGY"))
    );
    assert_eq!(definition, before);
}

#[test]
fn declared_keyed_family_parser_is_closed_and_keeps_one_inherited_meter() {
    use flow_model::keyed_expansions::KeyedExpansions;
    let (p, definition) = declared_fixture();
    let candidate = &definition["payload"]["keyed_expansions"];
    let mut cost = 0;
    assert_eq!(
        KeyedExpansions::parse(candidate, &p, &mut |n| {
            cost += n;
            Ok(())
        })
        .unwrap()
        .to_value(),
        *candidate
    );
    assert!(cost > 1);
    for available in [0, cost - 1, cost] {
        let mut left: usize = available;
        let result = KeyedExpansions::parse(candidate, &p, &mut |n| {
            left = left.checked_sub(n).ok_or(Error("RESOURCE_LIMIT"))?;
            Ok(())
        });
        if available == cost {
            assert!(result.is_ok());
        } else {
            assert_eq!(result.err(), Some(Error("RESOURCE_LIMIT")));
        }
    }
    for invalid in [
        Value::Null,
        json!([]),
        json!({}),
        json!({"format_version":1,"templates":[]}),
        json!({"format_version":1,"templates":null}),
    ] {
        assert!(KeyedExpansions::parse(&invalid, &p, &mut |_| Ok(())).is_err());
    }
    let mut duplicate = candidate.clone();
    duplicate["templates"]
        .as_array_mut()
        .unwrap()
        .push(candidate["templates"][0].clone());
    assert!(KeyedExpansions::parse(&duplicate, &p, &mut |_| Ok(())).is_err());
    let mut duplicate = candidate.clone();
    duplicate["templates"][0]["input_names"] = json!(["chunk", "chunk"]);
    assert!(KeyedExpansions::parse(&duplicate, &p, &mut |_| Ok(())).is_err());
}

#[test]
fn terminal_handler_graph_roots_count_only_control_parents() {
    let (p, mut definition) = fixture();
    let mut handler = definition["payload"]["tasks"][0].clone();
    handler["path"] = "handler".into();
    handler["control_rule"] = "all_failed".into();
    definition["payload"]["tasks"]
        .as_array_mut()
        .unwrap()
        .push(handler);
    let seal = |definition: &mut Value| {
        definition["record_id"] =
            identity::content_id("definition", &definition["payload"], p.limits)
                .unwrap()
                .into();
    };
    seal(&mut definition);
    let before = definition.clone();
    assert_eq!(
        flow_model::workflow::validate_definition(&definition, &p),
        Err(Error("INVALID_ROOT_CONTROL_RULE"))
    );
    assert_eq!(definition, before);
    definition["payload"]["tasks"][1]["bindings"]["chunk"] =
        json!({"kind":"output","task_path":"work","output_name":"result"});
    definition["payload"]["edges"] = json!([{"from_task":"work","to_task":"handler","kind":"DATA","output_name":"result","input_name":"chunk"}]);
    seal(&mut definition);
    assert_eq!(
        flow_model::workflow::validate_definition(&definition, &p),
        Err(Error("INVALID_ROOT_CONTROL_RULE"))
    );
    definition["payload"]["edges"].as_array_mut().unwrap().push(json!({"from_task":"work","to_task":"handler","kind":"CONTROL","output_name":null,"input_name":null}));
    seal(&mut definition);
    flow_model::workflow::validate_definition(&definition, &p).unwrap();
}

#[test]
fn selected_handler_subset_keeps_unactivated_rules_and_control_root_fences() {
    let (p, definition) = fixture();
    for rule in [
        "all_success",
        "all_done",
        "one_success",
        "one_done",
        "always",
        "none_failed_min_one_success",
    ] {
        let mut candidate = definition.clone();
        candidate["payload"]["tasks"][0]["control_rule"] = rule.into();
        candidate["record_id"] =
            identity::content_id("definition", &candidate["payload"], p.limits)
                .unwrap()
                .into();
        let before = candidate.clone();
        let result = flow_model::workflow::validate_definition(&candidate, &p);
        if matches!(rule, "all_success" | "all_done") {
            result.unwrap();
        } else if matches!(
            rule,
            "one_success" | "one_done" | "none_failed_min_one_success"
        ) {
            assert_eq!(result, Err(Error("INVALID_ROOT_CONTROL_RULE")), "{rule}");
        } else {
            assert_eq!(result, Err(Error("UNSUPPORTED_WORKFLOW_CONTRACT")));
        }
        assert_eq!(candidate, before);
    }
}

#[test]
fn explicit_literal_projection_preserves_fixed_bindings_effects_and_original_task() {
    let (p, definition) = fixture();
    let original = definition.clone();
    let template = KeyedTemplate::new(&definition, "work", &["chunk".into()], &p).unwrap();
    let row = json!({"key":"e\u{301}/part","inputs":{"chunk":{"tag":"int","decimal":"7"}}});
    let row_before = row.clone();
    let bound = template.bind_row(&row, &mut |_| Ok(())).unwrap();
    assert_eq!(bound.canonical_key(), "é/part".as_bytes());
    assert_eq!(
        bound.bindings()["chunk"],
        json!({"kind":"literal","value":{"tag":"int","decimal":"7"}})
    );
    assert_eq!(
        bound.bindings()["fixed"],
        definition["payload"]["tasks"][0]["bindings"]["fixed"]
    );
    assert_eq!(
        template.effect_declaration(),
        &definition["payload"]["tasks"][0]["effect_contract"]
    );
    assert_eq!(definition, original);
    assert_eq!(row, row_before);
    let mut changed = definition.clone();
    changed["payload"]["tasks"][0]["effect_contract"]["kind"] = "PURE".into();
    changed["record_id"] = identity::content_id("definition", &changed["payload"], p.limits)
        .unwrap()
        .into();
    assert_ne!(
        template.contract_id(),
        KeyedTemplate::new(&changed, "work", &["chunk".into()], &p)
            .unwrap()
            .contract_id()
    );
}

#[test]
fn missing_duplicate_and_nonliteral_row_inputs_refuse_without_candidate_mutation() {
    let (p, mut definition) = fixture();
    for inputs in [vec!["missing".into()], vec!["chunk".into(), "chunk".into()]] {
        let original = definition.clone();
        assert!(KeyedTemplate::new(&definition, "work", &inputs, &p).is_err());
        assert_eq!(definition, original);
    }
    definition["payload"]["tasks"][0]["bindings"]["chunk"] =
        json!({"kind":"context","field":"run_id"});
    definition["record_id"] = identity::content_id("definition", &definition["payload"], p.limits)
        .unwrap()
        .into();
    let before = definition.clone();
    assert_eq!(
        KeyedTemplate::new(&definition, "work", &["chunk".into()], &p)
            .err()
            .map(|e| e.0),
        Some("EXPANSION_LITERAL_INPUT_REQUIRED")
    );
    assert_eq!(definition, before);
}

#[test]
fn row_projection_refusal_is_complete_and_stops_meter_callbacks() {
    let (p, definition) = fixture();
    let template = KeyedTemplate::new(&definition, "work", &["chunk".into()], &p).unwrap();
    let row = json!({"key":"part","inputs":{"chunk":{"tag":"null"}}});
    let mut cost = 0;
    template
        .bind_row(&row, &mut |n| {
            cost += n;
            Ok(())
        })
        .unwrap();
    for allowance in [0, cost - 1, cost] {
        let mut left: usize = allowance;
        let mut stopped = false;
        let result = template.bind_row(&row, &mut |n| {
            assert!(!stopped);
            if let Some(next) = left.checked_sub(n) {
                left = next;
                Ok(())
            } else {
                stopped = true;
                Err(Error("RESOURCE_LIMIT"))
            }
        });
        if allowance == cost {
            assert!(result.is_ok());
            assert_eq!(left, 0);
        } else {
            assert_eq!(result.err().map(|e| e.0), Some("RESOURCE_LIMIT"));
        }
    }
    for bad in [
        json!(null),
        json!({"key":"a","inputs":{"fixed":{"tag":"null"}}}),
        json!({"key":"a","inputs":{"chunk":null}}),
    ] {
        let original = bad.clone();
        assert!(template.bind_row(&bad, &mut |_| Ok(())).is_err());
        assert_eq!(bad, original);
    }
}

#[test]
fn native_asset_descriptors_and_fixed_asset_coordinates_are_not_mapping_placeholders() {
    let (p, original) = fixture();
    let scope = json!({"name":["local"],"account_scope":"local","resource_scope":"local"});
    let key = json!({"namespace":"demo","path":["source"]});
    let external = json!({"key":key,"scope":scope,"partition":null,
        "reference":{"namespace":"sdk","account_scope":"local","resource_scope":"local","locator":"file.txt","read_binding":"LOCATION_ONLY",
            "version_id":null,"native_result_id":null,"schema_id":null,"observed_at_ms":"1","expires_at_ms":null,"integrity_digest":null,"observation_ids":[],"read_contract_id":null}});
    let request = flow_model::asset::ExternalAssetRequest::parse(&external, p.limits).unwrap();
    let key_value = serde_json::from_value(key.clone()).unwrap();
    let mut definition = original.clone();
    definition["payload"]["tasks"][0]["bindings"]["chunk"]["value"] =
        flow_model::asset_graph::descriptor_value(&key_value, &request, p.limits).unwrap();
    definition["payload"]["asset_graph"] = json!({"external":[external],"aliases":[],"reads":[{"task_path":"work","input_name":"chunk","key":key}]});
    definition["record_id"] = identity::content_id("definition", &definition["payload"], p.limits)
        .unwrap()
        .into();
    flow_model::workflow::validate_definition(&definition, &p).unwrap();
    let before = definition.clone();
    assert_eq!(
        KeyedTemplate::new(&definition, "work", &["chunk".into()], &p)
            .err()
            .map(|e| e.0),
        Some("EXPANSION_ASSET_INPUT_REQUIRES_MAPPING")
    );
    let safe = KeyedTemplate::new(&definition, "work", &["fixed".into()], &p).unwrap();
    let projected = safe
        .bind_row(
            &json!({"key":"part","inputs":{"fixed":{"tag":"int","decimal":"1"}}}),
            &mut |_| Ok(()),
        )
        .unwrap();
    assert_eq!(
        projected.bindings()["chunk"],
        definition["payload"]["tasks"][0]["bindings"]["chunk"]
    );
    assert_eq!(definition, before);

    let mut managed = original;
    managed["payload"]["assets"] = json!([{"key":{"namespace":"demo","path":["output"]},"scope":scope,"task_path":"work","output_name":"result","producer_name":"work"}]);
    managed["record_id"] = identity::content_id("definition", &managed["payload"], p.limits)
        .unwrap()
        .into();
    flow_model::workflow::validate_definition(&managed, &p).unwrap();
    assert_eq!(
        KeyedTemplate::new(&managed, "work", &["chunk".into()], &p)
            .err()
            .map(|e| e.0),
        Some("EXPANSION_ASSET_OUTPUT_REQUIRES_COORDINATE")
    );
}

#[test]
fn discovery_join_requires_exact_named_inputs_and_profile_and_binds_full_identity() {
    let (p, definition) = fixture();
    let template = KeyedTemplate::new(&definition, "work", &["chunk".into()], &p).unwrap();
    let digest = identity::blob_digest(b"rows");
    let producer = json!({"transport":"rustflow-keyed-rows-jsonl:1","command_id":format!("command:r128:{}","1".repeat(32)),"output_name":"rows",
        "result_id":format!("result:{digest}"),"blob_digest":digest,"byte_count":"1","completion_sequence":"7",
        "incarnation":format!("incarnation:r128:{}","2".repeat(32)),"owner_generation":"1","profile_id":p.profile_id});
    let observed = flow_model::discovery::KeyedDiscovery::new(
        &producer,
        &["chunk".into()],
        2,
        [&digest, &digest, &digest],
        p.limits,
    )
    .unwrap();
    let bound = template.bind_discovery(&observed, p.limits).unwrap();
    assert_eq!(
        bound.payload()["template_contract_id"],
        template.contract_id()
    );
    assert_eq!(
        bound.payload()["discovery_id"],
        observed.record()["record_id"]
    );
    let wrong_names = flow_model::discovery::KeyedDiscovery::new(
        &producer,
        &["fixed".into()],
        2,
        [&digest, &digest, &digest],
        p.limits,
    )
    .unwrap();
    assert_eq!(
        template
            .bind_discovery(&wrong_names, p.limits)
            .err()
            .map(|e| e.0),
        Some("EXPANSION_DISCOVERY_CONTRACT_MISMATCH")
    );
    let mut other = producer;
    other["profile_id"] = format!("profile:{}", identity::blob_digest(b"other")).into();
    let wrong_profile = flow_model::discovery::KeyedDiscovery::new(
        &other,
        &["chunk".into()],
        2,
        [&digest, &digest, &digest],
        p.limits,
    )
    .unwrap();
    assert!(template.bind_discovery(&wrong_profile, p.limits).is_err());
    assert_eq!(
        bound.contract_id(),
        template
            .bind_discovery(&observed, p.limits)
            .unwrap()
            .contract_id()
    );
}

#[test]
fn constructor_zero_short_and_exact_budgets_stop_without_partial_contract() {
    let (p, definition) = fixture();
    let before = definition.clone();
    let mut cost = 0usize;
    KeyedTemplate::new_with_meter(&definition, "work", &["chunk".into()], &p, &mut |n| {
        cost += n;
        Ok(())
    })
    .unwrap();
    for allowance in [0, cost - 1, cost] {
        let mut left = allowance;
        let mut stopped = false;
        let result =
            KeyedTemplate::new_with_meter(&definition, "work", &["chunk".into()], &p, &mut |n| {
                assert!(!stopped);
                match left.checked_sub(n) {
                    Some(next) => {
                        left = next;
                        Ok(())
                    }
                    None => {
                        stopped = true;
                        Err(Error("RESOURCE_LIMIT"))
                    }
                }
            });
        if allowance == cost {
            assert!(result.is_ok());
            assert_eq!(left, 0);
        } else {
            assert_eq!(result.err().map(|e| e.0), Some("RESOURCE_LIMIT"));
        }
        assert_eq!(definition, before);
    }
}

#[test]
fn complete_candidate_has_stable_safe_path_and_preserves_template_contracts() {
    let (p, definition) = fixture();
    let original = definition.clone();
    let template = KeyedTemplate::new(&definition, "work", &["chunk".into()], &p).unwrap();
    let row = json!({"key":"e\u{301}/part","inputs":{"chunk":{"tag":"int","decimal":"7"}}});
    let candidate = template.candidate(&row, &p, &mut |_| Ok(())).unwrap();
    assert!(
        candidate.task()["path"]
            .as_str()
            .unwrap()
            .starts_with("work.__map_")
    );
    assert!(!candidate.task()["path"].as_str().unwrap().contains('/'));
    assert_eq!(
        candidate.task()["effect_contract"],
        definition["payload"]["tasks"][0]["effect_contract"]
    );
    assert_eq!(
        candidate.task()["implementation"],
        definition["payload"]["tasks"][0]["implementation"]
    );
    let mut equivalent = row;
    equivalent["key"] = "é/part".into();
    assert_eq!(
        template
            .candidate(&equivalent, &p, &mut |_| Ok(()))
            .unwrap()
            .task(),
        candidate.task()
    );
    assert_eq!(
        identity::canonical(candidate.task(), p.limits).unwrap(),
        candidate.canonical_bytes()
    );
    assert_eq!(definition, original);
}

#[test]
fn grouped_task_paths_keep_their_admitted_prefix_and_do_not_embed_business_keys() {
    let (p, mut definition) = fixture();
    definition["payload"]["tasks"][0]["path"] = "group/group/work".into();
    definition["record_id"] = identity::content_id("definition", &definition["payload"], p.limits)
        .unwrap()
        .into();
    let before = definition.clone();
    let template =
        KeyedTemplate::new(&definition, "group/group/work", &["chunk".into()], &p).unwrap();
    let row = json!({"key":"../arbitrary/key","inputs":{"chunk":{"tag":"null"}}});
    let original = row.clone();
    let candidate = template.candidate(&row, &p, &mut |_| Ok(())).unwrap();
    let path = candidate.task()["path"].as_str().unwrap();
    assert!(path.starts_with("group/group/work.__map_"));
    assert_eq!(path.split('/').collect::<Vec<_>>().len(), 3);
    assert!(!path.contains("arbitrary"));
    assert_eq!(definition, before);
    assert_eq!(row, original);
}

fn resized_profile(
    base: &profile::OperationalProfile,
    changes: &[(&str, usize)],
) -> profile::OperationalProfile {
    let mut raw = base.payload.clone();
    for (name, value) in changes {
        raw["limits"][name] = value.to_string().into();
    }
    raw["profile_id"] = identity::content_id(
        "profile",
        &raw,
        flow_model::Limits {
            bytes: 65536,
            depth: 16,
            nodes: 2048,
            integer_digits: 20,
        },
    )
    .unwrap()
    .into();
    profile::parse(&serde_json::to_vec(&raw).unwrap(), true).unwrap()
}

fn graph_fixture() -> (profile::OperationalProfile, Value) {
    let (p, mut definition) = fixture();
    let task = definition["payload"]["tasks"][0].clone();
    for path in ["parent", "left", "right"] {
        let mut next = task.clone();
        next["path"] = path.into();
        definition["payload"]["tasks"]
            .as_array_mut()
            .unwrap()
            .push(next);
    }
    definition["payload"]["edges"] = json!([
        {"from_task":"parent","to_task":"work","kind":"CONTROL","output_name":null,"input_name":null},
        {"from_task":"work","to_task":"left","kind":"CONTROL","output_name":null,"input_name":null},
        {"from_task":"work","to_task":"right","kind":"CONTROL","output_name":null,"input_name":null},
        {"from_task":"parent","to_task":"left","kind":"CONTROL","output_name":null,"input_name":null}
    ]);
    definition["record_id"] = identity::content_id("definition", &definition["payload"], p.limits)
        .unwrap()
        .into();
    (p, definition)
}

fn joined_graph_fixture() -> (profile::OperationalProfile, Value) {
    let (p, mut definition) = graph_fixture();
    let scope = json!({"name":["local"],"account_scope":"local","resource_scope":"local"});
    let key = |name| json!({"namespace":"joined","path":[name]});
    let external = json!({"key":key("outside"),"scope":scope,"partition":null,
        "reference":{"namespace":"sdk","account_scope":"local","resource_scope":"local","locator":"file.txt","read_binding":"LOCATION_ONLY",
            "version_id":null,"native_result_id":null,"schema_id":null,"observed_at_ms":"1","expires_at_ms":null,"integrity_digest":null,"observation_ids":[],"read_contract_id":null}});
    let view = flow_model::asset_graph::ViewDeclaration {
        key: serde_json::from_value(key("view")).unwrap(),
        inputs: vec![
            serde_json::from_value(key("alias")).unwrap(),
            serde_json::from_value(key("managed")).unwrap(),
        ],
        expression: "union".into(),
        scope: serde_json::from_value(scope.clone()).unwrap(),
    };
    let pin = flow_model::asset_graph::RegisteredDeclaration {
        key: serde_json::from_value(key("pin")).unwrap(),
        target_binding_id: format!("asset_binding:sha256:{}", "1".repeat(64)),
        target_key: serde_json::from_value(key("remote")).unwrap(),
        scope: serde_json::from_value(scope.clone()).unwrap(),
    };
    for (name, value) in [
        (
            "view_source",
            flow_model::asset_graph::view_descriptor_value(&view.key, &view, p.limits).unwrap(),
        ),
        (
            "pin_source",
            flow_model::asset_graph::registered_descriptor_value(&pin.key, &pin, p.limits).unwrap(),
        ),
    ] {
        definition["payload"]["tasks"][0]["bindings"][name] =
            json!({"kind":"literal","value":value});
    }
    definition["payload"]["assets"] = json!([{"key":key("managed"),"scope":scope,"task_path":"parent","output_name":"result","producer_name":"parent"}]);
    definition["payload"]["asset_graph"] = json!({"external":[external],"aliases":[{"key":key("alias"),"target":key("outside"),"scope":scope}],
        "views":[view],"registered":[pin],"reads":[{"task_path":"work","input_name":"view_source","key":key("view")},{"task_path":"work","input_name":"pin_source","key":key("pin")}]});
    definition["record_id"] = identity::content_id("definition", &definition["payload"], p.limits)
        .unwrap()
        .into();
    (p, definition)
}

#[test]
fn joined_envelope_counts_every_asset_kind_and_copied_reads_like_native_graph_admission() {
    let (base, definition) = joined_graph_fixture();
    let original = definition.clone();
    for count in 0..4 {
        let p = resized_profile(
            &base,
            &[("graph_nodes", 9 + count), ("graph_edges", 10 + 5 * count)],
        );
        let template = KeyedTemplate::new(&definition, "work", &["chunk".into()], &p).unwrap();
        let envelope = template
            .graph_envelope(count as u64, &p, &mut |_| Ok(()))
            .unwrap();
        let mut expanded = definition.clone();
        for index in 0..count {
            let row = json!({"key":format!("part-{index}"),"inputs":{"chunk":{"tag":"null"}}});
            let candidate = template.candidate(&row, &p, &mut |_| Ok(())).unwrap();
            let path = candidate.task()["path"].clone();
            expanded["payload"]["tasks"]
                .as_array_mut()
                .unwrap()
                .push(candidate.task().clone());
            for edge in definition["payload"]["edges"].as_array().unwrap() {
                if edge["from_task"] == "work" || edge["to_task"] == "work" {
                    let mut edge = edge.clone();
                    for field in ["from_task", "to_task"] {
                        if edge[field] == "work" {
                            edge[field] = path.clone();
                        }
                    }
                    expanded["payload"]["edges"]
                        .as_array_mut()
                        .unwrap()
                        .push(edge);
                }
            }
            for read in definition["payload"]["asset_graph"]["reads"]
                .as_array()
                .unwrap()
            {
                let mut read = read.clone();
                read["task_path"] = path.clone();
                expanded["payload"]["asset_graph"]["reads"]
                    .as_array_mut()
                    .unwrap()
                    .push(read);
            }
        }
        // Independent enumeration: 5 logical vertices, producer/alias/two view
        // input edges plus the actual authored and copied read lists.
        assert_eq!(
            envelope.nodes,
            expanded["payload"]["tasks"].as_array().unwrap().len() as u64 + 5
        );
        assert_eq!(
            envelope.edges,
            expanded["payload"]["edges"].as_array().unwrap().len() as u64
                + 4
                + expanded["payload"]["asset_graph"]["reads"]
                    .as_array()
                    .unwrap()
                    .len() as u64
        );
        expanded["record_id"] = identity::content_id("definition", &expanded["payload"], p.limits)
            .unwrap()
            .into();
        flow_model::workflow::validate_definition(&expanded, &p).unwrap();
        if count > 0 {
            for changes in [
                vec![("graph_nodes", 8 + count), ("graph_edges", 10 + 5 * count)],
                vec![("graph_nodes", 9 + count), ("graph_edges", 9 + 5 * count)],
            ] {
                let short = resized_profile(&base, &changes);
                let template =
                    KeyedTemplate::new(&definition, "work", &["chunk".into()], &short).unwrap();
                assert!(
                    template
                        .task_graph_envelope(count as u64, &short, &mut |_| Ok(()))
                        .is_ok()
                );
                assert_eq!(
                    template
                        .graph_envelope(count as u64, &short, &mut |_| Ok(()))
                        .err(),
                    Some(Error("RESOURCE_LIMIT"))
                );
                assert_eq!(
                    flow_model::workflow::validate_definition(&expanded, &short),
                    Err(Error("RESOURCE_LIMIT"))
                );
            }
        }
    }
    assert_eq!(definition, original);
}

#[test]
fn joined_graph_envelope_stops_at_zero_short_and_exact_work() {
    let (p, definition) = joined_graph_fixture();
    let template = KeyedTemplate::new(&definition, "work", &["chunk".into()], &p).unwrap();
    for allowance in [0usize, 1, 2] {
        let mut left = allowance;
        let mut calls = 0;
        let result = template.graph_envelope(2, &p, &mut |n| {
            calls += 1;
            left = left.checked_sub(n).ok_or(Error("RESOURCE_LIMIT"))?;
            Ok(())
        });
        assert_eq!(calls, if allowance == 0 { 1 } else { 2 });
        assert_eq!(result.is_ok(), allowance == 2);
    }
}

#[test]
fn composed_graph_counts_cross_template_edges_against_materialized_native_definitions() {
    use flow_model::expansion_template::GraphEnvelope;
    let (base, definition) = joined_graph_fixture();
    let before = definition.clone();
    for m in 0..4usize {
        for n in 0..4usize {
            let nodes = 9 + m + n;
            let edges = 10 + 5 * m + 2 * n + m * n;
            let p = resized_profile(&base, &[("graph_nodes", nodes), ("graph_edges", edges)]);
            let work = KeyedTemplate::new(&definition, "work", &["chunk".into()], &p).unwrap();
            let left = KeyedTemplate::new(&definition, "left", &["chunk".into()], &p).unwrap();
            let specs = [(&work, m as u64), (&left, n as u64)];
            let got = GraphEnvelope::composed(&definition, &specs, &p, &mut |_| Ok(())).unwrap();
            let mut expanded = definition.clone();
            let mut families = std::collections::BTreeMap::new();
            for (path, template, count) in [("work", &work, m), ("left", &left, n)] {
                let mut paths = vec![json!(path)];
                for index in 0..count {
                    let row =
                        json!({"key":format!("part-{index}"),"inputs":{"chunk":{"tag":"null"}}});
                    let candidate = template.candidate(&row, &p, &mut |_| Ok(())).unwrap();
                    let child = candidate.task()["path"].clone();
                    expanded["payload"]["tasks"]
                        .as_array_mut()
                        .unwrap()
                        .push(candidate.task().clone());
                    for read in definition["payload"]["asset_graph"]["reads"]
                        .as_array()
                        .unwrap()
                    {
                        if read["task_path"] == path {
                            let mut read = read.clone();
                            read["task_path"] = child.clone();
                            expanded["payload"]["asset_graph"]["reads"]
                                .as_array_mut()
                                .unwrap()
                                .push(read);
                        }
                    }
                    paths.push(child);
                }
                families.insert(path, paths);
            }
            let mut all_edges = Vec::new();
            for edge in definition["payload"]["edges"].as_array().unwrap() {
                let from = edge["from_task"].as_str().unwrap();
                let to = edge["to_task"].as_str().unwrap();
                let default_from = vec![json!(from)];
                let default_to = vec![json!(to)];
                for source in families.get(from).unwrap_or(&default_from) {
                    for target in families.get(to).unwrap_or(&default_to) {
                        let mut copy = edge.clone();
                        copy["from_task"] = source.clone();
                        copy["to_task"] = target.clone();
                        all_edges.push(copy);
                    }
                }
            }
            expanded["payload"]["edges"] = json!(all_edges);
            assert_eq!(
                got.nodes,
                expanded["payload"]["tasks"].as_array().unwrap().len() as u64 + 5
            );
            assert_eq!(
                got.edges,
                all_edges.len() as u64
                    + 4
                    + expanded["payload"]["asset_graph"]["reads"]
                        .as_array()
                        .unwrap()
                        .len() as u64
            );
            expanded["record_id"] =
                identity::content_id("definition", &expanded["payload"], p.limits)
                    .unwrap()
                    .into();
            flow_model::workflow::validate_definition(&expanded, &p).unwrap();
            assert_eq!(
                GraphEnvelope::composed(&definition, &[specs[1], specs[0]], &p, &mut |_| Ok(()))
                    .unwrap(),
                got
            );
            if n == 0 {
                assert_eq!(
                    work.graph_envelope(m as u64, &p, &mut |_| Ok(())).unwrap(),
                    got
                );
            }
            if m > 0 && n > 0 {
                for (node_limit, edge_limit) in [(nodes, edges - 1), (nodes - 1, edges)] {
                    let short = resized_profile(
                        &base,
                        &[("graph_nodes", node_limit), ("graph_edges", edge_limit)],
                    );
                    let work =
                        KeyedTemplate::new(&definition, "work", &["chunk".into()], &short).unwrap();
                    let left =
                        KeyedTemplate::new(&definition, "left", &["chunk".into()], &short).unwrap();
                    assert_eq!(
                        GraphEnvelope::composed(
                            &definition,
                            &[(&work, m as u64), (&left, n as u64)],
                            &short,
                            &mut |_| Ok(())
                        )
                        .err(),
                        Some(Error("RESOURCE_LIMIT"))
                    );
                    assert_eq!(
                        flow_model::workflow::validate_definition(&expanded, &short),
                        Err(Error("RESOURCE_LIMIT"))
                    );
                }
            }
        }
    }
    assert_eq!(definition, before);
}

#[test]
fn composed_graph_rejects_duplicate_foreign_overflow_and_latched_meter_without_mutation() {
    use flow_model::expansion_template::GraphEnvelope;
    let (p, definition) = graph_fixture();
    let original = definition.clone();
    let work = KeyedTemplate::new(&definition, "work", &["chunk".into()], &p).unwrap();
    let left = KeyedTemplate::new(&definition, "left", &["chunk".into()], &p).unwrap();
    assert_eq!(
        GraphEnvelope::composed(&definition, &[(&work, 0), (&work, 1)], &p, &mut |_| Ok(())).err(),
        Some(Error("DUPLICATE_EXPANSION_TEMPLATE"))
    );
    let mut other = definition.clone();
    other["payload"]["dag_id"] = json!("other");
    other["record_id"] = identity::content_id("definition", &other["payload"], p.limits)
        .unwrap()
        .into();
    assert_eq!(
        GraphEnvelope::composed(&other, &[(&work, 1)], &p, &mut |_| Ok(())).err(),
        Some(Error("EXPANSION_DEFINITION_MISMATCH"))
    );
    let changed = resized_profile(&p, &[("graph_nodes", 100)]);
    assert_eq!(
        GraphEnvelope::composed(&definition, &[(&work, 1)], &changed, &mut |_| Ok(())).err(),
        Some(Error("EXPANSION_PROFILE_MISMATCH"))
    );
    for counts in [(u64::MAX, 0), (u64::MAX / 2 - 10, u64::MAX / 2 - 10)] {
        assert_eq!(
            GraphEnvelope::composed(
                &definition,
                &[(&work, counts.0), (&left, counts.1)],
                &p,
                &mut |_| Ok(())
            )
            .err(),
            Some(Error("RESOURCE_LIMIT"))
        );
    }
    let expected = GraphEnvelope::composed(&definition, &[], &p, &mut |_| Ok(())).unwrap();
    assert_eq!((expected.nodes, expected.edges), (4, 4));
    let mut cost = 0usize;
    let expected = GraphEnvelope::composed(&definition, &[(&work, 2), (&left, 3)], &p, &mut |n| {
        cost += n;
        Ok(())
    })
    .unwrap();
    for allowance in [0, cost - 1, cost] {
        let mut remaining = allowance;
        let mut stopped = false;
        let result =
            GraphEnvelope::composed(&definition, &[(&work, 2), (&left, 3)], &p, &mut |n| {
                assert!(!stopped);
                match remaining.checked_sub(n) {
                    Some(next) => {
                        remaining = next;
                        Ok(())
                    }
                    None => {
                        stopped = true;
                        Err(Error("RESOURCE_LIMIT"))
                    }
                }
            });
        if allowance == cost {
            assert_eq!(result.unwrap(), expected);
            assert_eq!(remaining, 0);
        } else {
            assert_eq!(result.err(), Some(Error("RESOURCE_LIMIT")));
        }
    }
    assert_eq!(definition, original);
}

#[test]
fn stale_definition_ids_cannot_authenticate_template_creation_or_composed_edge_counts() {
    use flow_model::expansion_template::GraphEnvelope;
    let (p, definition) = graph_fixture();
    let template = KeyedTemplate::new(&definition, "work", &["chunk".into()], &p).unwrap();
    let mut stale = definition.clone();
    stale["payload"]["tasks"][0]["path"] = json!("renamed");
    for edge in stale["payload"]["edges"].as_array_mut().unwrap() {
        for field in ["from_task", "to_task"] {
            if edge[field] == "work" {
                edge[field] = json!("renamed");
            }
        }
    }
    // This legacy shape/semantic validator does not authenticate content IDs.
    flow_model::workflow::validate_definition(&stale, &p).unwrap();
    let before = stale.clone();
    assert_eq!(
        KeyedTemplate::new(&stale, "renamed", &["chunk".into()], &p)
            .err()
            .map(|e| e.0),
        Some("EXPANSION_DEFINITION_MISMATCH")
    );
    assert_eq!(
        GraphEnvelope::composed(&stale, &[(&template, 2)], &p, &mut |_| Ok(())).err(),
        Some(Error("EXPANSION_DEFINITION_MISMATCH"))
    );
    assert_eq!(stale, before);
    stale["record_id"] = identity::content_id("definition", &stale["payload"], p.limits)
        .unwrap()
        .into();
    let renamed = KeyedTemplate::new(&stale, "renamed", &["chunk".into()], &p).unwrap();
    assert_eq!(
        GraphEnvelope::composed(&definition, &[(&renamed, 2)], &p, &mut |_| Ok(())).err(),
        Some(Error("EXPANSION_DEFINITION_MISMATCH"))
    );
    assert!(GraphEnvelope::composed(&stale, &[(&renamed, 2)], &p, &mut |_| Ok(())).is_ok());
    let mut forged_id = definition.clone();
    forged_id["record_id"] = stale["record_id"].clone();
    assert_eq!(
        KeyedTemplate::new(&forged_id, "work", &["chunk".into()], &p)
            .err()
            .map(|e| e.0),
        Some("EXPANSION_DEFINITION_MISMATCH")
    );
}

#[test]
fn borrowed_definition_batch_matches_public_contracts_and_removes_only_repeated_admission() {
    use flow_model::expansion_template::{GraphEnvelope, ValidatedExpansionDefinition};
    let (p, definition) = graph_fixture();
    let original = definition.clone();
    let inputs = ["chunk".into()];
    let mut standalone = 0usize;
    let work = KeyedTemplate::new_with_meter(&definition, "work", &inputs, &p, &mut |n| {
        standalone += n;
        Ok(())
    })
    .unwrap();
    let left = KeyedTemplate::new_with_meter(&definition, "left", &inputs, &p, &mut |n| {
        standalone += n;
        Ok(())
    })
    .unwrap();
    let expected = GraphEnvelope::composed(&definition, &[(&work, 2), (&left, 3)], &p, &mut |n| {
        standalone += n;
        Ok(())
    })
    .unwrap();
    let run = |charge: &mut dyn FnMut(usize) -> Result<(), Error>| {
        // Adapt a sized callback to the existing explicit metering API.
        let mut meter = |n| charge(n);
        let admitted = ValidatedExpansionDefinition::new_with_meter(&definition, &p, &mut meter)?;
        let a = admitted.template("work", &inputs, &mut meter)?;
        let b = admitted.template("left", &inputs, &mut meter)?;
        assert_eq!(a.payload(), work.payload());
        assert_eq!(a.contract_id(), work.contract_id());
        assert_eq!(b.payload(), left.payload());
        assert_eq!(b.contract_id(), left.contract_id());
        admitted.composed(&[(&a, 2), (&b, 3)], &mut meter)
    };
    let mut shared = 0usize;
    assert_eq!(
        run(&mut |n| {
            shared += n;
            Ok(())
        })
        .unwrap(),
        expected
    );
    let mut header = definition.clone();
    header["payload"] = Value::Null;
    let admission_bytes = identity::canonical(&header, p.limits).unwrap().len()
        + identity::canonical(&definition["payload"], p.limits)
            .unwrap()
            .len()
        + 1;
    assert_eq!(standalone - shared, 2 * admission_bytes - 1);
    for allowance in [0, shared - 1, shared] {
        let mut remaining = allowance;
        let mut stopped = false;
        let result = run(&mut |n| {
            assert!(!stopped, "no work after refusal");
            if let Some(next) = remaining.checked_sub(n) {
                remaining = next;
                Ok(())
            } else {
                stopped = true;
                Err(Error("RESOURCE_LIMIT"))
            }
        });
        if allowance == shared {
            assert_eq!(result.unwrap(), expected);
            assert_eq!(remaining, 0);
        } else {
            assert_eq!(result.err(), Some(Error("RESOURCE_LIMIT")));
        }
    }
    assert_eq!(definition, original);
}

#[test]
fn borrowed_definition_admission_refuses_stale_and_late_invalid_records_without_mutation() {
    use flow_model::expansion_template::ValidatedExpansionDefinition;
    let (p, definition) = graph_fixture();
    let mut stale = definition.clone();
    stale["payload"]["dag_id"] = "changed".into();
    let mut forged = definition.clone();
    forged["record_id"] = identity::content_id("definition", &stale["payload"], p.limits)
        .unwrap()
        .into();
    let mut invalid = definition.clone();
    invalid["payload"]["tasks"]
        .as_array_mut()
        .unwrap()
        .last_mut()
        .unwrap()["control_rule"] = "always".into();
    reseal(&mut invalid, &p);
    for candidate in [Value::Null, json!([]), stale, forged, invalid] {
        let before = candidate.clone();
        assert!(
            ValidatedExpansionDefinition::new_with_meter(&candidate, &p, &mut |_| Ok(())).is_err()
        );
        assert_eq!(candidate, before);
    }
}

#[test]
fn borrowed_definition_keeps_whole_record_limits_and_foreign_template_refusals() {
    use flow_model::expansion_template::ValidatedExpansionDefinition;
    fn shape(value: &Value) -> (usize, usize) {
        let children: Vec<_> = match value {
            Value::Object(fields) => fields.values().collect(),
            Value::Array(items) => items.iter().collect(),
            _ => Vec::new(),
        };
        children.into_iter().fold((1, 0), |(nodes, depth), child| {
            let (child_nodes, child_depth) = shape(child);
            (nodes + child_nodes, depth.max(child_depth + 1))
        })
    }
    let (mut p, definition) = graph_fixture();
    let bytes = identity::canonical(&definition, p.limits).unwrap().len();
    let (nodes, depth) = shape(&definition);
    let normal = p.limits;
    for limits in [
        flow_model::Limits {
            bytes,
            nodes,
            depth,
            ..normal
        },
        flow_model::Limits {
            bytes: bytes - 1,
            ..normal
        },
        flow_model::Limits {
            nodes: nodes - 1,
            ..normal
        },
        flow_model::Limits {
            depth: depth - 1,
            ..normal
        },
    ] {
        p.limits = limits;
        // Whole-record structural admission is necessary, not sufficient:
        // schema/graph validation also inherits these exact caller limits.
        let expected = identity::canonical(&definition, limits)
            .map(drop)
            .and_then(|_| flow_model::workflow::validate_definition(&definition, &p));
        let actual = ValidatedExpansionDefinition::new_with_meter(&definition, &p, &mut |_| Ok(()))
            .map(drop);
        assert_eq!(actual, expected, "limits {limits:?}");
    }
    p.limits = normal;
    let inputs = ["chunk".into()];
    let work = KeyedTemplate::new(&definition, "work", &inputs, &p).unwrap();
    let mut other = definition.clone();
    other["payload"]["dag_id"] = "foreign".into();
    reseal(&mut other, &p);
    let admitted =
        ValidatedExpansionDefinition::new_with_meter(&other, &p, &mut |_| Ok(())).unwrap();
    assert_eq!(
        admitted.composed(&[(&work, 2)], &mut |_| Ok(())).err(),
        Some(Error("EXPANSION_DEFINITION_MISMATCH"))
    );
    let mut cost = 0;
    let fresh = admitted
        .template("work", &inputs, &mut |n| {
            cost += n;
            Ok(())
        })
        .unwrap();
    let selected = flow_model::task_context::select_task(&other, "work", p.limits).unwrap();
    assert!(cost > identity::canonical(selected, p.limits).unwrap().len());
    for allowance in [0, cost - 1, cost] {
        let mut remaining = allowance;
        let mut stopped = false;
        let result = admitted.template("work", &inputs, &mut |n| {
            assert!(!stopped);
            if let Some(next) = remaining.checked_sub(n) {
                remaining = next;
                Ok(())
            } else {
                stopped = true;
                Err(Error("RESOURCE_LIMIT"))
            }
        });
        if allowance == cost {
            assert_eq!(result.unwrap().payload(), fresh.payload());
            assert_eq!(remaining, 0);
        } else {
            assert_eq!(result.err().map(|error| error.0), Some("RESOURCE_LIMIT"));
        }
    }
}

fn safety_fixture() -> (profile::OperationalProfile, Value) {
    let (base, mut definition) = graph_fixture();
    let p = resized_profile(
        &base,
        &[
            ("worker_count", 4),
            ("cpu_units", 4),
            ("memory_reservation_bytes", 3072),
        ],
    );
    for task in definition["payload"]["tasks"].as_array_mut().unwrap() {
        if task["path"] == "work" || task["path"] == "left" {
            task["effect_contract"]["kind"] = json!("PURE");
        } else {
            // Merely naming a scope/dedup contract must not infer isolation.
            task["effect_contract"]["scope_id"] =
                json!(format!("contract:sha256:{}", "2".repeat(64)));
            task["effect_contract"]["dedup_contract_id"] =
                json!(format!("contract:sha256:{}", "3".repeat(64)));
        }
    }
    definition["record_id"] = identity::content_id("definition", &definition["payload"], p.limits)
        .unwrap()
        .into();
    (p, definition)
}

#[test]
fn expansion_dispatch_declared_effects_and_repeated_instance_resources_match_independent_oracle() {
    use flow_model::expansion_safety::{ConcurrencyRequirement, ExpansionSafety};
    let (p, definition) = safety_fixture();
    let before = definition.clone();
    let safety = ExpansionSafety::new(&definition, &p, &mut |_| Ok(())).unwrap();
    let names = ["work", "parent", "left", "right"];
    for requested in names {
        assert_eq!(
            safety.requirement(requested).unwrap(),
            if matches!(requested, "work" | "left") {
                ConcurrencyRequirement::DeclaredPure
            } else {
                ConcurrencyRequirement::Exclusive
            }
        );
        for count in 0..4u32 {
            for encoded in 0..4usize.pow(count) {
                let mut index = encoded;
                let active = (0..count)
                    .map(|_| {
                        let name = names[index % 4];
                        index /= 4;
                        name
                    })
                    .collect::<Vec<_>>();
                let expected = if count > 0
                    && (!matches!(requested, "work" | "left")
                        || active.iter().any(|name| !matches!(*name, "work" | "left")))
                {
                    Err(Error("EXPANSION_EFFECT_CONFLICT"))
                } else if count >= 3 {
                    Err(Error("RESOURCE_BUSY"))
                } else {
                    Ok(())
                };
                assert_eq!(
                    safety.check_dispatch(requested, active.iter().copied(), &p, &mut |_| Ok(())),
                    expected,
                    "{requested} {active:?}"
                );
            }
        }
    }
    assert_eq!(
        safety.check_dispatch("work", ["work", "work"], &p, &mut |_| Ok(())),
        Ok(())
    );
    assert_eq!(
        safety.check_dispatch("work", ["work", "work", "work"], &p, &mut |_| Ok(())),
        Err(Error("RESOURCE_BUSY"))
    );
    assert_eq!(
        safety.check_dispatch("missing", [], &p, &mut |_| Ok(())),
        Err(Error("EXPANSION_TASK_NOT_FOUND"))
    );
    assert_eq!(
        safety.check_dispatch("work", ["missing"], &p, &mut |_| Ok(())),
        Err(Error("EXPANSION_TASK_NOT_FOUND"))
    );
    assert_eq!(definition, before);
}

#[test]
fn expansion_dispatch_resource_dimensions_identity_and_meters_remain_fail_closed() {
    use flow_model::expansion_safety::ExpansionSafety;
    let (base, mut definition) = safety_fixture();
    for task in definition["payload"]["tasks"].as_array_mut().unwrap() {
        task["effect_contract"]["kind"] = json!("PURE");
        task["resources"]["staging_bytes"] = json!("2");
        task["resources"]["log_bytes"] = json!("2");
    }
    definition["record_id"] =
        identity::content_id("definition", &definition["payload"], base.limits)
            .unwrap()
            .into();
    let limits = [
        ("worker_count", 4),
        ("cpu_units", 4),
        ("memory_reservation_bytes", 4096),
        ("staging_bytes", 8),
        ("log_memory_bytes", 8),
        ("log_spool_bytes", 8),
    ];
    for (field, short) in [
        ("worker_count", 2),
        ("cpu_units", 2),
        ("memory_reservation_bytes", 2048),
        ("staging_bytes", 4),
        ("log_memory_bytes", 4),
        ("log_spool_bytes", 4),
    ] {
        let mut changes = limits.to_vec();
        changes.iter_mut().find(|(key, _)| *key == field).unwrap().1 = short;
        let p = resized_profile(&base, &changes);
        let safety = ExpansionSafety::new(&definition, &p, &mut |_| Ok(())).unwrap();
        assert_eq!(
            safety.check_dispatch("work", ["left"], &p, &mut |_| Ok(())),
            Ok(())
        );
        assert_eq!(
            safety.check_dispatch("work", ["left", "left"], &p, &mut |_| Ok(())),
            Err(Error("RESOURCE_BUSY")),
            "{field}"
        );
    }
    let p = resized_profile(&base, &limits);
    let mut cost = 0usize;
    ExpansionSafety::new(&definition, &p, &mut |n| {
        cost += n;
        Ok(())
    })
    .unwrap();
    for allowance in [0, cost - 1, cost] {
        let mut left = allowance;
        let mut stopped = false;
        let result = ExpansionSafety::new(&definition, &p, &mut |n| {
            assert!(!stopped);
            match left.checked_sub(n) {
                Some(next) => {
                    left = next;
                    Ok(())
                }
                None => {
                    stopped = true;
                    Err(Error("RESOURCE_LIMIT"))
                }
            }
        });
        assert_eq!(result.is_ok(), allowance == cost);
    }
    let safety = ExpansionSafety::new(&definition, &p, &mut |_| Ok(())).unwrap();
    let mut cost = 0usize;
    safety
        .check_dispatch("work", ["left"], &p, &mut |n| {
            cost += n;
            Ok(())
        })
        .unwrap();
    for allowance in [0, cost - 1, cost] {
        let mut left = allowance;
        let mut stopped = false;
        let result = safety.check_dispatch("work", ["left"], &p, &mut |n| {
            assert!(!stopped);
            match left.checked_sub(n) {
                Some(next) => {
                    left = next;
                    Ok(())
                }
                None => {
                    stopped = true;
                    Err(Error("RESOURCE_LIMIT"))
                }
            }
        });
        assert_eq!(result.is_ok(), allowance == cost);
    }
    let changed = resized_profile(&p, &[("worker_count", 3)]);
    assert_eq!(
        safety.check_dispatch("work", [], &changed, &mut |_| Ok(())),
        Err(Error("EXPANSION_PROFILE_MISMATCH"))
    );
    let mut stale = definition.clone();
    stale["payload"]["dag_id"] = json!("stale");
    assert_eq!(
        ExpansionSafety::new(&stale, &p, &mut |_| Ok(()))
            .err()
            .map(|e| e.0),
        Some("EXPANSION_DEFINITION_MISMATCH")
    );
}

#[test]
fn provider_observation_and_managed_effects_do_not_infer_disjointness_from_ids() {
    use flow_model::expansion_safety::{ConcurrencyRequirement, ExpansionSafety};
    let (p, original) = safety_fixture();
    for kind in ["OBSERVATION", "MANAGED"] {
        let mut definition = original.clone();
        let task = &mut definition["payload"]["tasks"][1];
        task["implementation"] = json!({"kind":"provider_operation","provider_id":"fixture.provider","operation":"fixture","resource_ref":"fixture-resource", "contract_id":format!("contract:sha256:{}","1".repeat(64)),"implementation_id":format!("fingerprint:sha256:{}","1".repeat(64)),"environment_id":format!("environment:sha256:{}","1".repeat(64))});
        task["effect_contract"]["kind"] = json!(kind);
        definition["record_id"] =
            identity::content_id("definition", &definition["payload"], p.limits)
                .unwrap()
                .into();
        let safety = ExpansionSafety::new(&definition, &p, &mut |_| Ok(())).unwrap();
        assert_eq!(
            safety.requirement("parent"),
            Ok(ConcurrencyRequirement::Exclusive)
        );
        assert_eq!(
            safety.check_dispatch("parent", [], &p, &mut |_| Ok(())),
            Ok(())
        );
        for (requested, active) in [("work", "parent"), ("parent", "work"), ("parent", "parent")] {
            assert_eq!(
                safety.check_dispatch(requested, [active], &p, &mut |_| Ok(())),
                Err(Error("EXPANSION_EFFECT_CONFLICT"))
            );
        }
    }
}

#[test]
fn expansion_safety_rejects_malformed_or_unsupported_definitions_without_mutation() {
    use flow_model::expansion_safety::ExpansionSafety;
    let (p, original) = safety_fixture();
    let mut unsupported = original.clone();
    unsupported["payload"]["tasks"][0]["effect_contract"]["kind"] = json!("IDEMPOTENT_MUTATION");
    unsupported["record_id"] =
        identity::content_id("definition", &unsupported["payload"], p.limits)
            .unwrap()
            .into();
    assert_eq!(
        ExpansionSafety::new(&unsupported, &p, &mut |_| Ok(()))
            .err()
            .map(|e| e.0),
        Some("UNSUPPORTED_WORKFLOW_CONTRACT")
    );
    let mut resource = original.clone();
    resource["payload"]["tasks"][0]["resources"] = json!(7);
    for definition in [json!(null), json!(7), json!([]), resource] {
        let before = definition.clone();
        assert!(ExpansionSafety::new(&definition, &p, &mut |_| Ok(())).is_err());
        assert_eq!(definition, before);
    }
}

#[test]
fn managed_only_declarations_are_conservatively_counted_without_reinterpreting_legacy_admission() {
    let (base, mut definition) = graph_fixture();
    definition["payload"]["assets"] = json!([{"key":{"namespace":"joined","path":["managed"]},"scope":{"name":["local"],"account_scope":"local","resource_scope":"local"},"task_path":"parent","output_name":"result","producer_name":"parent"}]);
    definition["record_id"] =
        identity::content_id("definition", &definition["payload"], base.limits)
            .unwrap()
            .into();
    assert!(definition["payload"].get("asset_graph").is_none());
    let before = definition.clone();
    let exact = resized_profile(&base, &[("graph_nodes", 7), ("graph_edges", 11)]);
    let template = KeyedTemplate::new(&definition, "work", &["chunk".into()], &exact).unwrap();
    let graph = template.graph_envelope(2, &exact, &mut |_| Ok(())).unwrap();
    assert_eq!((graph.nodes, graph.edges), (7, 11));
    // Existing authored validation omits the logical extension when asset_graph
    // is absent. Keep that legacy behavior, but do not undercount new expansion.
    let short = resized_profile(&base, &[("graph_nodes", 6), ("graph_edges", 11)]);
    flow_model::workflow::validate_definition(&definition, &short).unwrap();
    let template = KeyedTemplate::new(&definition, "work", &["chunk".into()], &short).unwrap();
    assert!(
        template
            .task_graph_envelope(2, &short, &mut |_| Ok(()))
            .is_ok()
    );
    assert_eq!(
        template.graph_envelope(2, &short, &mut |_| Ok(())).err(),
        Some(Error("RESOURCE_LIMIT"))
    );
    assert_eq!(definition, before);
}

#[test]
fn single_template_graph_envelope_matches_materialized_incident_edge_oracle() {
    let (p, definition) = graph_fixture();
    let before = definition.clone();
    let template = KeyedTemplate::new(&definition, "work", &["chunk".into()], &p).unwrap();
    for count in 0..9 {
        let mut tasks = definition["payload"]["tasks"].as_array().unwrap().clone();
        let mut edges = definition["payload"]["edges"].as_array().unwrap().clone();
        for index in 0..count {
            let path = format!("oracle-{index}");
            tasks.push(json!({"path":path}));
            for original in definition["payload"]["edges"].as_array().unwrap() {
                if original["from_task"] == "work" || original["to_task"] == "work" {
                    let mut edge = original.clone();
                    for field in ["from_task", "to_task"] {
                        if edge[field] == "work" {
                            edge[field] = path.clone().into();
                        }
                    }
                    edges.push(edge);
                }
            }
        }
        let got = template
            .task_graph_envelope(count, &p, &mut |_| Ok(()))
            .unwrap();
        assert_eq!(got.tasks, tasks.len() as u64);
        assert_eq!(got.edges, edges.len() as u64);
    }
    assert_eq!(definition, before);
}

#[test]
fn graph_envelope_exact_limits_overflow_profile_and_meter_refuse_without_mutation() {
    let (base, definition) = graph_fixture();
    let before = definition.clone();
    for (nodes, edges, accepted) in [(7, 13, true), (6, 13, false), (7, 12, false)] {
        let p = resized_profile(&base, &[("graph_nodes", nodes), ("graph_edges", edges)]);
        let template = KeyedTemplate::new(&definition, "work", &["chunk".into()], &p).unwrap();
        assert!(template.task_graph_envelope(2, &p, &mut |_| Ok(())).is_ok());
        let result = template.task_graph_envelope(3, &p, &mut |_| Ok(()));
        assert_eq!(result.is_ok(), accepted);
        if !accepted {
            assert_eq!(result.err(), Some(Error("RESOURCE_LIMIT")));
        }
    }
    let template = KeyedTemplate::new(&definition, "work", &["chunk".into()], &base).unwrap();
    for count in [u64::MAX, u64::MAX / 2] {
        assert_eq!(
            template
                .task_graph_envelope(count, &base, &mut |_| Ok(()))
                .err(),
            Some(Error("RESOURCE_LIMIT"))
        );
    }
    let changed = resized_profile(&base, &[("graph_nodes", 100)]);
    assert_eq!(
        template
            .task_graph_envelope(0, &changed, &mut |_| Ok(()))
            .err(),
        Some(Error("EXPANSION_PROFILE_MISMATCH"))
    );
    for allowance in [0usize, 1] {
        let mut calls = 0;
        let mut left = allowance;
        let result = template.task_graph_envelope(1, &base, &mut |n| {
            calls += 1;
            left = left.checked_sub(n).ok_or(Error("RESOURCE_LIMIT"))?;
            Ok(())
        });
        assert_eq!(calls, 1);
        assert_eq!(result.is_ok(), allowance == 1);
    }
    assert_eq!(definition, before);
}

fn nodes(value: &Value) -> usize {
    1 + match value {
        Value::Object(items) => items.values().map(nodes).sum(),
        Value::Array(items) => items.iter().map(nodes).sum(),
        _ => 0,
    }
}

fn assert_aggregate_refusal(p: &profile::OperationalProfile, definition: &Value, row: Value) {
    let template = KeyedTemplate::new(definition, "work", &["chunk".into()], p).unwrap();
    let admitted = flow_model::expansion_template::ValidatedExpansionDefinition::new_with_meter(
        definition,
        p,
        &mut |_| Ok(()),
    )
    .unwrap();
    let view_template = admitted
        .template_admitted("work", &["chunk".into()], &mut |_| Ok(()))
        .unwrap();
    let before = row.clone();
    flow_model::value::validate(
        &row["inputs"]["chunk"],
        flow_model::Limits {
            bytes: p.limit("inline_value_bytes").unwrap(),
            ..p.limits
        },
    )
    .unwrap();
    identity::canonical(&row, p.limits).unwrap();
    let projected = template.bind_row(&row, &mut |_| Ok(())).unwrap();
    identity::canonical(projected.bindings(), p.limits).unwrap();
    // Independent complete-object oracle: the original (shorter) path already
    // exceeds the limit, even though the value, row and bindings each fit.
    let mut aggregate = definition["payload"]["tasks"][0].clone();
    aggregate["bindings"] = projected.bindings().clone();
    assert_eq!(
        identity::canonical(&aggregate, p.limits).err().map(|e| e.0),
        Some("RESOURCE_LIMIT")
    );
    assert_eq!(
        template
            .candidate(&row, p, &mut |_| Ok(()))
            .err()
            .map(|e| e.0),
        Some("RESOURCE_LIMIT")
    );
    assert_eq!(row, before);
    assert_eq!(
        view_template
            .candidate_view(&row, &mut |_| Ok(()))
            .err()
            .map(|e| e.0),
        Some("RESOURCE_LIMIT")
    );
    template
        .candidate(
            &json!({"key":"small","inputs":{"chunk":{"tag":"null"}}}),
            p,
            &mut |_| Ok(()),
        )
        .unwrap();
}

#[test]
fn valid_values_rows_and_bindings_cannot_bypass_whole_task_bytes_nodes_or_depth() {
    let (base, definition) = fixture();
    let cap = identity::canonical(&definition, base.limits).unwrap().len() + 64;
    let p = resized_profile(
        &base,
        &[
            ("metadata_document_bytes", cap),
            ("inline_value_bytes", cap),
        ],
    );
    let template = KeyedTemplate::new(&definition, "work", &["chunk".into()], &p).unwrap();
    let row = json!({"key":"part","inputs":{"chunk":{"tag":"text","value":""}}});
    let overhead = identity::canonical(
        template.bind_row(&row, &mut |_| Ok(())).unwrap().bindings(),
        p.limits,
    )
    .unwrap()
    .len();
    let row =
        json!({"key":"part","inputs":{"chunk":{"tag":"text","value":"x".repeat(cap-overhead-1)}}});
    assert_aggregate_refusal(&p, &definition, row);

    let p = resized_profile(&base, &[("source_depth", 31), ("value_depth", 31)]);
    let mut value = json!({"tag":"null"});
    for _ in 0..14 {
        value = json!({"tag":"list","items":[value]});
    }
    assert_aggregate_refusal(
        &p,
        &definition,
        json!({"key":"part","inputs":{"chunk":value}}),
    );

    let p = resized_profile(&base, &[("parser_work", 8192)]);
    let template = KeyedTemplate::new(&definition, "work", &["chunk".into()], &p).unwrap();
    let empty = json!({"key":"part","inputs":{"chunk":{"tag":"list","items":[]}}});
    let overhead = nodes(
        template
            .bind_row(&empty, &mut |_| Ok(()))
            .unwrap()
            .bindings(),
    );
    let count = (p.limits.nodes - overhead) / 2;
    let row = json!({"key":"part","inputs":{"chunk":{"tag":"list","items":vec![json!({"tag":"null"});count]}}});
    assert_aggregate_refusal(&p, &definition, row);
}

#[test]
fn complete_candidate_short_work_returns_no_candidate_and_preserves_inputs() {
    let (p, definition) = fixture();
    let template = KeyedTemplate::new(&definition, "work", &["chunk".into()], &p).unwrap();
    let row = json!({"key":"part","inputs":{"chunk":{"tag":"int","decimal":"1"}}});
    let original = row.clone();
    let mut cost = 0usize;
    template
        .candidate(&row, &p, &mut |n| {
            cost += n;
            Ok(())
        })
        .unwrap();
    for allowance in [0, cost - 1, cost] {
        let mut left = allowance;
        let mut stopped = false;
        let candidate = template.candidate(&row, &p, &mut |n| {
            assert!(!stopped);
            match left.checked_sub(n) {
                Some(next) => {
                    left = next;
                    Ok(())
                }
                None => {
                    stopped = true;
                    Err(Error("RESOURCE_LIMIT"))
                }
            }
        });
        if allowance == cost {
            assert!(candidate.is_ok());
            assert_eq!(left, 0);
        } else {
            assert_eq!(candidate.err().map(|e| e.0), Some("RESOURCE_LIMIT"));
        }
        assert_eq!(row, original);
    }
}
