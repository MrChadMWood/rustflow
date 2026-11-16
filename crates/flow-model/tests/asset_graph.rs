//! Direct native authored-graph admission, independent of SDK/frontends.
use flow_model::{Error, asset, asset_graph, definition, identity, profile::OperationalProfile};
use serde_json::{Value, json};

fn profile() -> OperationalProfile {
    flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap()
}
fn id(domain: &str) -> String {
    format!("{domain}:sha256:{}", "1".repeat(64))
}
fn scope() -> Value {
    json!({"name":["local"],"account_scope":"local","resource_scope":"local"})
}
fn key(name: &str) -> Value {
    json!({"namespace":"demo","path":[name]})
}
fn external() -> Value {
    json!({"key":key("outside"),"scope":scope(),"partition":null,
        "reference":{"namespace":"sdk","account_scope":"local","resource_scope":"local","locator":"file.txt","read_binding":"LOCATION_ONLY",
            "version_id":null,"native_result_id":null,"schema_id":null,"observed_at_ms":"1","expires_at_ms":null,"integrity_digest":null,"observation_ids":[],"read_contract_id":null}})
}
fn candidate(p: &OperationalProfile) -> Value {
    let request = asset::ExternalAssetRequest::parse(&external(), p.limits).unwrap();
    let requested = serde_json::from_value(key("alias")).unwrap();
    json!({"dag_id":"mixed","tasks":[{
        "path":"produce","implementation":{"kind":"python","module":"tasks","qualname":"produce.__wrapped__","source_identity":id("fingerprint"),"environment_id":id("environment")},
        "bindings":{"source":{"kind":"literal","value":asset_graph::descriptor_value(&requested,&request,p.limits).unwrap()}},
        "outputs":[{"name":"result","optional":false,"codec":"json","codec_version":"1","schema_id":null,"managed":true}],
        "control_rule":"all_success","effect_contract":{"kind":"OPAQUE","adapter_id":null,"scope_id":null,"dedup_contract_id":null},
        "dependency_contract":{"mode":"OPAQUE_NONCACHEABLE","code_ids":[id("fingerprint")],"environment_id":id("environment"),"context_fields":[],"scope_observation_ids":[]},
        "configuration":{"tag":"map","entries":{}},"execution_policy_id":id("policy"),
        "resources":{"workers":"1","cpu_units":"1","memory_bytes":"1024","staging_bytes":"0","log_bytes":"0","external":{}},
        "mapping_id":null,"partition_policy_id":null,"branch_contract_id":null,"continuation_contract_id":null,"required_validator_ids":[]}],
        "edges":[],"component_lock_ids":[],"construction_observation_ids":[],"parameters":{"tag":"map","entries":{}},"schedule_id":null,"partition_policy_ids":[],"required_outputs":[],"operational_policy_id":id("policy"),
        "assets":[{"key":key("managed"),"scope":scope(),"task_path":"produce","output_name":"result","producer_name":"produce"}],
        "asset_graph":{"external":[external()],"aliases":[{"key":key("alias"),"target":key("outside"),"scope":scope()}],
            "reads":[{"task_path":"produce","input_name":"source","key":key("alias")}]}})
}
fn validate(payload: &Value, p: &OperationalProfile) -> Result<(), Error> {
    let record = json!({"schema_version":1,"record_type":"definition","record_id":identity::content_id("definition",payload,p.limits)?,"payload":payload});
    definition::validate_graph(&record, p)
}

#[test]
fn logical_vertices_and_relations_share_exact_native_graph_budgets() {
    let mut p = profile();
    let payload = candidate(&p);
    p.payload["limits"]["graph_nodes"] = json!("4");
    p.payload["limits"]["graph_edges"] = json!("3");
    assert_eq!(validate(&payload, &p), Ok(()));
    p.payload["limits"]["graph_nodes"] = json!("3");
    assert_eq!(validate(&payload, &p), Err(Error("RESOURCE_LIMIT")));
    p.payload["limits"]["graph_nodes"] = json!("4");
    p.payload["limits"]["graph_edges"] = json!("2");
    assert_eq!(validate(&payload, &p), Err(Error("RESOURCE_LIMIT")));
}

#[test]
fn declarations_reads_scope_strength_and_missing_null_are_native_boundaries() {
    let p = profile();
    let valid = candidate(&p);
    assert_eq!(validate(&valid, &p), Ok(()));
    let mut missing = valid.clone();
    missing["asset_graph"]["external"][0]
        .as_object_mut()
        .unwrap()
        .remove("partition");
    let mut scope = valid.clone();
    scope["asset_graph"]["aliases"][0]["scope"]["account_scope"] = json!("other");
    let mut duplicate = valid.clone();
    duplicate["asset_graph"]["external"][0]["key"] = key("managed");
    let mut claim = valid.clone();
    claim["tasks"][0]["bindings"]["source"]["value"]["entries"]["reference_strength"]["value"] =
        json!("IMMUTABLE_SNAPSHOT");
    let mut reuse = valid.clone();
    reuse["tasks"][0]["dependency_contract"]["mode"] = json!("DECLARED_TRUSTED");
    for (input, expected) in [
        (missing, "INVALID_FIELDS"),
        (scope, "VIRTUAL_ASSET_SCOPE_MISMATCH"),
        (duplicate, "DUPLICATE_ASSET_DECLARATION"),
        (claim, "ASSET_READ_BINDING_MISMATCH"),
        (reuse, "UNVERIFIED_ASSET_READ_REUSE"),
    ] {
        let before = input.clone();
        assert_eq!(validate(&input, &p), Err(Error(expected)));
        assert_eq!(input, before);
    }
}

#[test]
fn native_combined_and_alias_only_cycles_refuse_without_frontend_help() {
    let p = profile();
    let mut mixed = candidate(&p);
    mixed["asset_graph"]["aliases"][0]["target"] = key("managed");
    mixed["tasks"][0]["bindings"]["source"] =
        json!({"kind":"output","task_path":"produce","output_name":"result"});
    mixed["edges"] = json!([{"from_task":"produce","to_task":"produce","kind":"DATA","output_name":"result","input_name":"source"}]);
    assert_eq!(
        validate(&mixed, &p),
        Err(Error("INVALID_ASSET_GRAPH_CYCLE"))
    );
    let mut aliases = candidate(&p);
    aliases["asset_graph"]["reads"] = json!([]);
    aliases["asset_graph"]["aliases"] = json!([{"key":key("a"),"target":key("b"),"scope":scope()},{"key":key("b"),"target":key("a"),"scope":scope()}]);
    assert_eq!(
        validate(&aliases, &p),
        Err(Error("INVALID_ASSET_GRAPH_CYCLE"))
    );
}

#[test]
fn old_payloads_omit_new_meaning_and_native_result_descriptors_remain_unverified() {
    let p = profile();
    let mut old = candidate(&p);
    old.as_object_mut().unwrap().remove("asset_graph");
    old["tasks"][0]["bindings"]["source"] = json!({"kind":"literal","value":{"tag":"null"}});
    assert_eq!(validate(&old, &p), Ok(()));
    let mut request = external();
    request["reference"]["read_binding"] = json!("NATIVE_RESULT");
    request["reference"]["native_result_id"] = json!(id("result"));
    let parsed = asset::ExternalAssetRequest::parse(&request, p.limits).unwrap();
    let descriptor = asset_graph::descriptor_value(&parsed.key, &parsed, p.limits).unwrap();
    assert_eq!(
        descriptor["entries"]["reference_strength"]["value"],
        "NATIVE_RESULT_REFERENCE_UNVERIFIED"
    );
    assert_eq!(
        descriptor["entries"]["resolution_authority"]["value"],
        "DECLARATION_ONLY"
    );
}

#[test]
fn views_preserve_expression_set_semantics_and_require_physical_prerequisites() {
    let p = profile();
    let mut value = candidate(&p);
    value["asset_graph"]["reads"] = json!([]);
    value["tasks"][0]["bindings"]["source"] = json!({"kind":"literal","value":{"tag":"null"}});
    let view = json!({"key":key("view"),"inputs":[key("managed")],"scope":scope(),"expression":" opaque λ\n "});
    value["asset_graph"]["views"] = json!([view]);
    let parsed: asset_graph::ViewDeclaration = serde_json::from_value(view.clone()).unwrap();
    let mut consumer = value["tasks"][0].clone();
    consumer["path"] = json!("consumer");
    consumer["bindings"]["source"] = json!({"kind":"literal","value":asset_graph::view_descriptor_value(&parsed.key,&parsed,p.limits).unwrap()});
    value["tasks"].as_array_mut().unwrap().push(consumer);
    value["asset_graph"]["reads"] =
        json!([{"task_path":"consumer","input_name":"source","key":key("view")}]);
    assert_eq!(
        validate(&value, &p),
        Err(Error("VIEW_PREREQUISITE_MISMATCH"))
    );
    value["edges"] = json!([{"from_task":"produce","to_task":"consumer","kind":"CONTROL","output_name":null,"input_name":null}]);
    assert_eq!(validate(&value, &p), Ok(()));
    assert_eq!(
        value["asset_graph"]["views"][0]["expression"],
        " opaque λ\n "
    );
    let mut duplicate = value.clone();
    duplicate["asset_graph"]["views"][0]["inputs"] = json!([key("managed"), key("managed")]);
    assert_eq!(validate(&duplicate, &p), Err(Error("DUPLICATE_VIEW_INPUT")));
    let mut empty = value.clone();
    empty["asset_graph"]["views"][0]["expression"] = json!("");
    assert!(validate(&empty, &p).is_err());
    let mut legacy = candidate(&p);
    let graph = asset_graph::AssetGraph::parse(&legacy, &p)
        .unwrap()
        .unwrap();
    assert_eq!(serde_json::to_value(graph).unwrap(), legacy["asset_graph"]);
    legacy["asset_graph"]["views"] = json!([]);
    assert!(
        !serde_json::to_value(
            asset_graph::AssetGraph::parse(&legacy, &p)
                .unwrap()
                .unwrap()
        )
        .unwrap()
        .as_object()
        .unwrap()
        .contains_key("views")
    );
}

#[test]
fn pinned_targets_are_metadata_leaves_not_current_same_key_producers() {
    let p = profile();
    let mut value = candidate(&p);
    let pin = asset_graph::RegisteredDeclaration {
        key: serde_json::from_value(key("pin")).unwrap(),
        target_key: serde_json::from_value(key("managed")).unwrap(),
        target_binding_id: id("asset_binding"),
        scope: serde_json::from_value(scope()).unwrap(),
    };
    value["asset_graph"]["registered"] = json!([pin]);
    value["asset_graph"]["aliases"][0]["target"] = key("pin");
    let requested = serde_json::from_value(key("alias")).unwrap();
    value["tasks"][0]["bindings"]["source"] = json!({"kind":"literal","value":asset_graph::registered_descriptor_value(&requested,&pin,p.limits).unwrap()});
    assert_eq!(validate(&value, &p), Ok(()));
    assert!(value["edges"].as_array().unwrap().is_empty());
    let mut forged = value.clone();
    forged["tasks"][0]["bindings"]["source"]["value"]["entries"]["target_binding_id"]["value"] =
        json!(format!("asset_binding:sha256:{}", "2".repeat(64)));
    assert_eq!(
        validate(&forged, &p),
        Err(Error("ASSET_READ_BINDING_MISMATCH"))
    );
    let legacy = candidate(&p);
    assert_eq!(
        serde_json::to_value(
            asset_graph::AssetGraph::parse(&legacy, &p)
                .unwrap()
                .unwrap()
        )
        .unwrap(),
        legacy["asset_graph"]
    );
}
