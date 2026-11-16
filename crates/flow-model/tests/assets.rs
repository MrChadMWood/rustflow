//! Independent logical-identity, qualified-reference and hostile declaration controls.
use flow_model::{
    Limits,
    asset::{self, AssetKey, AssetPayload},
    external_ref::ReadBinding,
};
use serde_json::{Value, json};

fn limits() -> Limits {
    Limits {
        bytes: 65536,
        depth: 32,
        nodes: 4096,
        integer_digits: 64,
    }
}
fn id(domain: &str, digit: &str) -> String {
    format!("{domain}:sha256:{}", digit.repeat(64))
}
fn scope() -> Value {
    json!({"name":["production"],"account_scope":"account-a","resource_scope":"orders"})
}
fn definition(key: &str) -> Value {
    json!({"asset_key_id":key,"revision":"1","kind":"MANAGED","description":"orders","owners":["data"],"tags":{},"partition_space_id":null,
        "inputs":[],"producer_names":["daily"],"check_contract_ids":[],"automation_policy_id":null,"publication_scope":["warehouse"]})
}
fn binding(key: &str) -> Value {
    json!({"asset_key_id":key,"asset_definition_id":id("asset_definition","1"),"scope":scope(),"partition":null,
        "target":{"kind":"PRODUCED","producer_binding_id":id("producer_binding","2"),"output":{"task_path":"produce","output_name":"data"}}})
}
fn external() -> Value {
    json!({"namespace":"ordinary-sdk","account_scope":"account-a","resource_scope":"orders","locator":"https://example.invalid/orders",
        "read_binding":"LOCATION_ONLY","version_id":null,"native_result_id":null,"schema_id":null,"observed_at_ms":"100","expires_at_ms":null,
        "integrity_digest":null,"observation_ids":[],"read_contract_id":null})
}

#[test]
fn logical_asset_golden_is_independent_of_producer_location_attempt_and_scope() {
    let key = AssetPayload::Key(AssetKey::new("finance", &["orders".into()], limits()).unwrap())
        .record(limits())
        .unwrap();
    // Independently computed with CPython json/hashlib and the retained D03 preimage.
    assert_eq!(
        key["record_id"],
        "asset_key:sha256:aeb4ff85bdb67cb4d80900bd72de3212ba3af6efe52df8fe142370b65653dff3"
    );
    let mut first = binding(key["record_id"].as_str().unwrap());
    let a = AssetPayload::parse("asset_binding", &first, limits())
        .unwrap()
        .record(limits())
        .unwrap();
    first["target"]["output"]["task_path"] = json!("renamed");
    first["scope"]["name"] = json!(["branch-42"]);
    let b = AssetPayload::parse("asset_binding", &first, limits())
        .unwrap()
        .record(limits())
        .unwrap();
    assert_eq!(a["payload"]["asset_key_id"], b["payload"]["asset_key_id"]);
    assert_ne!(a["record_id"], b["record_id"]);
    let unicode = AssetKey::new("finance", &["e\u{301}".into()], limits()).unwrap();
    assert_eq!(unicode.path, ["é"]);
    assert!(AssetKey::new("finance", &["a".into(), "a".into()], limits()).is_ok());
}

#[test]
fn weak_locations_and_declared_pinning_never_become_native_snapshot_evidence() {
    let raw = external();
    let AssetPayload::External(weak) =
        AssetPayload::parse("external_data_ref", &raw, limits()).unwrap()
    else {
        panic!()
    };
    assert_eq!(weak.strength(), "MUTABLE_LOCATION_ONLY");
    let mut strong_claim = raw.clone();
    strong_claim["version_id"] = json!("v7");
    assert!(AssetPayload::parse("external_data_ref", &strong_claim, limits()).is_err());
    strong_claim["read_binding"] = json!("DECLARED_VERSION");
    strong_claim["read_contract_id"] = json!(id("contract", "1"));
    let AssetPayload::External(declared) =
        AssetPayload::parse("external_data_ref", &strong_claim, limits()).unwrap()
    else {
        panic!()
    };
    assert_eq!(declared.strength(), "DECLARED_PINNING_UNVERIFIED");
    assert_eq!(declared.read_binding, ReadBinding::DeclaredVersion);
    strong_claim["expires_at_ms"] = json!("99");
    assert!(AssetPayload::parse("external_data_ref", &strong_claim, limits()).is_err());
}

#[test]
fn missing_null_unknown_and_primitive_fields_remain_distinct_and_do_not_mutate_candidates() {
    let valid = definition(&id("asset_key", "1"));
    assert!(AssetPayload::parse("asset_definition", &valid, limits()).is_ok());
    let mut malformed = valid.clone();
    malformed
        .as_object_mut()
        .unwrap()
        .remove("partition_space_id");
    let mut unknown = valid.clone();
    unknown["trust_me"] = json!(true);
    for candidate in [json!(null), json!(1), json!([]), malformed, unknown] {
        let before = candidate.clone();
        assert!(AssetPayload::parse("asset_definition", &candidate, limits()).is_err());
        assert_eq!(candidate, before);
    }
    let mut invalid_scope = binding(&id("asset_key", "1"));
    invalid_scope["scope"] = json!(1);
    assert!(AssetPayload::parse("asset_binding", &invalid_scope, limits()).is_err());
}

#[test]
fn finite_sparse_partition_members_are_exact_and_absence_is_not_null() {
    let space = json!({"axes":["tenant"],"members":[{"tenant":{"tag":"null"}},{"tenant":{"tag":"text","value":"a"}}]});
    assert!(AssetPayload::parse("partition_space", &space, limits()).is_ok());
    let mut duplicate = space.clone();
    duplicate["members"][1] = duplicate["members"][0].clone();
    assert!(AssetPayload::parse("partition_space", &duplicate, limits()).is_err());
    let mut wrong = space.clone();
    wrong["members"][1] = json!({"other":{"tag":"null"}});
    assert!(AssetPayload::parse("partition_space", &wrong, limits()).is_err());
    let no_partition = binding(&id("asset_key", "1"));
    let mut null_coordinate = no_partition.clone();
    null_coordinate["partition"] =
        json!({"space_revision_id":id("partition_space","2"),"values":{"tenant":{"tag":"null"}}});
    let a = AssetPayload::parse("asset_binding", &no_partition, limits())
        .unwrap()
        .record(limits())
        .unwrap();
    let b = AssetPayload::parse("asset_binding", &null_coordinate, limits())
        .unwrap()
        .record(limits())
        .unwrap();
    assert_ne!(a["record_id"], b["record_id"]);
}

#[test]
fn records_reject_forged_identity_and_obey_native_whole_value_bounds() {
    let key = AssetPayload::Key(AssetKey::new("finance", &["orders".into()], limits()).unwrap())
        .record(limits())
        .unwrap();
    assert!(asset::parse_record(&key, limits()).is_ok());
    let mut forged = key.clone();
    forged["record_id"] = json!(id("asset_key", "0"));
    assert!(asset::parse_record(&forged, limits()).is_err());
    assert!(
        asset::parse_record(
            &key,
            Limits {
                bytes: 16,
                ..limits()
            }
        )
        .is_err()
    );
}

// Candidate syntax only: these references do not assert a committed family.
fn collection_consumption() -> Value {
    json!({"workflow_id":format!("command:r128:{}", "1".repeat(32)),
        "run_id":format!("run:r128:{}", "2".repeat(32)),
        "producer_task_path":"group/template",
        "reference":{"kind":"WORKFLOW_EXPANSION_COLLECTION:1",
            "producer_command_id":format!("command:r128:{}", "3".repeat(32)),
            "output_name":"data","seal_id":id("expansion","4"),
            "family_sequence":"12","family_digest":format!("sha256:{}", "5".repeat(64))}})
}

fn materialization() -> Value {
    json!({"asset_key_id":id("asset_key","1"),
        "asset_definition_id":id("asset_definition","2"),
        "asset_binding_id":id("asset_binding","3"),
        "producer_binding_id":id("producer_binding","4"),
        "scope":scope(),"partition":null,"result_id":id("result","5"),
        "producer_command_id":format!("command:r128:{}", "6".repeat(32)),
        "producer_attempt_id":format!("attempt:r128:{}", "7".repeat(32)),
        "definition_id":id("definition","8"),"environment_id":id("environment","9"),
        "consumed_result_ids":{"scalar":id("result","a")},"metadata":{"tag":"null"}})
}

fn collection_materialization() -> Value {
    let mut candidate = materialization();
    candidate["consumed_collections"] = json!({"rows":collection_consumption()});
    candidate
}

#[test]
fn collection_materialization_preserves_exact_and_short_whole_payload_bounds() {
    fn shape(value: &Value) -> (usize, usize) {
        let children: Vec<&Value> = match value {
            Value::Array(items) => items.iter().collect(),
            Value::Object(fields) => fields.values().collect(),
            _ => Vec::new(),
        };
        children
            .into_iter()
            .map(shape)
            .fold((1, 0), |(nodes, depth), child| {
                (nodes + child.0, depth.max(child.1 + 1))
            })
    }
    let candidate = collection_materialization();
    let original = candidate.clone();
    let (nodes, depth) = shape(&candidate);
    let exact = Limits {
        bytes: flow_model::identity::canonical(&candidate, limits())
            .unwrap()
            .len(),
        nodes,
        depth,
        ..limits()
    };
    let parsed = AssetPayload::parse("materialization", &candidate, exact).unwrap();
    parsed.validate(exact).unwrap();
    for short in [
        Limits {
            bytes: exact.bytes - 1,
            ..exact
        },
        Limits {
            nodes: exact.nodes - 1,
            ..exact
        },
        Limits {
            depth: exact.depth - 1,
            ..exact
        },
    ] {
        assert!(AssetPayload::parse("materialization", &candidate, short).is_err());
        assert!(parsed.validate(short).is_err());
        assert_eq!(candidate, original);
    }
}

#[test]
fn historical_materialization_omits_collection_map_without_changing_bytes_or_identity() {
    let candidate = materialization();
    let before = flow_model::identity::canonical(&candidate, limits()).unwrap();
    let parsed = AssetPayload::parse("materialization", &candidate, limits()).unwrap();
    let AssetPayload::Materialization(item) = &parsed else {
        panic!()
    };
    assert!(item.consumed_collections.is_empty());
    assert!(
        parsed
            .value()
            .unwrap()
            .get("consumed_collections")
            .is_none()
    );
    let record = parsed.record(limits()).unwrap();
    assert_eq!(
        flow_model::identity::canonical(&record["payload"], limits()).unwrap(),
        before
    );
    assert_eq!(
        record["record_id"],
        flow_model::identity::content_id("materialization", &candidate, limits()).unwrap()
    );
}

#[test]
fn collection_materialization_round_trips_compact_named_references_without_member_results() {
    let mut candidate = collection_materialization();
    candidate["consumed_collections"]["again"] = collection_consumption();
    // No member Result is required by this syntax. In particular the native
    // resolver, not this model, must establish whether a family is empty.
    candidate["consumed_result_ids"] = json!({});
    let parsed = AssetPayload::parse("materialization", &candidate, limits()).unwrap();
    assert_eq!(parsed.value().unwrap(), candidate);
    let AssetPayload::Materialization(item) = &parsed else {
        panic!()
    };
    assert_eq!(item.consumed_collections.len(), 2);
    assert_eq!(
        item.consumed_collections["rows"]
            .reference(limits())
            .unwrap()
            .to_value(),
        candidate["consumed_collections"]["rows"]["reference"]
    );
    assert_eq!(
        item.consumed_collections["rows"].producer_task_path(),
        "group/template"
    );
    let record = parsed.record(limits()).unwrap();
    assert_eq!(asset::parse_record(&record, limits()).unwrap(), parsed);
}

#[test]
fn collection_consumption_constructor_reuses_reference_grammar_and_checks_scope_and_bounds() {
    use flow_model::{asset::CollectionConsumption, collection_input::CollectionReference};
    let raw = collection_consumption();
    let reference = CollectionReference::parse(&raw["reference"], limits()).unwrap();
    let workflow = raw["workflow_id"].as_str().unwrap();
    let run = raw["run_id"].as_str().unwrap();
    let item =
        CollectionConsumption::new(workflow, run, "group/template", reference, limits()).unwrap();
    assert_eq!(serde_json::to_value(&item).unwrap(), raw);
    assert_eq!(item.workflow_id(), workflow);
    assert_eq!(item.run_id(), run);
    for (workflow, run, path) in [
        ("workflow:r128:bad", run, "group/template"),
        (workflow, "run:sha256:bad", "group/template"),
        (workflow, run, ""),
        (workflow, run, "/template"),
        (workflow, run, "group//template"),
        (workflow, run, "group/"),
    ] {
        assert!(CollectionConsumption::new(workflow, run, path, reference, limits()).is_err());
    }
    assert!(
        CollectionConsumption::new(
            workflow,
            run,
            "group/template",
            reference,
            Limits {
                bytes: 16,
                ..limits()
            }
        )
        .is_err()
    );
}

#[test]
fn collection_consumption_rejects_null_empty_unknown_missing_and_late_invalid_without_mutation() {
    let valid = collection_materialization();
    let mut candidates = Vec::new();
    for invalid in [
        json!(null),
        json!({}),
        json!([]),
        json!(true),
        json!("rows"),
    ] {
        let mut candidate = valid.clone();
        candidate["consumed_collections"] = invalid;
        candidates.push(candidate);
    }
    for invalid in [json!(null), json!({}), json!([]), json!(false)] {
        let mut candidate = valid.clone();
        candidate["consumed_collections"]["rows"] = invalid;
        candidates.push(candidate);
    }
    for field in ["workflow_id", "run_id", "producer_task_path", "reference"] {
        let mut missing = valid.clone();
        missing["consumed_collections"]["rows"]
            .as_object_mut()
            .unwrap()
            .remove(field);
        candidates.push(missing);
        let mut null = valid.clone();
        null["consumed_collections"]["rows"][field] = Value::Null;
        candidates.push(null);
    }
    for field in [
        "kind",
        "producer_command_id",
        "output_name",
        "seal_id",
        "family_sequence",
        "family_digest",
    ] {
        let mut missing = valid.clone();
        missing["consumed_collections"]["rows"]["reference"]
            .as_object_mut()
            .unwrap()
            .remove(field);
        candidates.push(missing);
        let mut null = valid.clone();
        null["consumed_collections"]["rows"]["reference"][field] = Value::Null;
        candidates.push(null);
    }
    let mut unknown = valid.clone();
    unknown["trust_me"] = json!(true);
    candidates.push(unknown);
    let mut unknown = valid.clone();
    unknown["consumed_collections"]["rows"]["members"] = json!([]);
    candidates.push(unknown);
    for (field, invalid) in [
        ("family_sequence", json!("0")),
        ("family_sequence", json!("01")),
        ("family_sequence", json!("9223372036854775808")),
        ("family_sequence", json!(12)),
        ("family_digest", json!("sha256:bad")),
        ("seal_id", json!(id("result", "4"))),
        ("result_id", json!(id("result", "4"))),
        ("member_results", json!([])),
    ] {
        let mut candidate = valid.clone();
        candidate["consumed_collections"]["rows"]["reference"][field] = invalid;
        candidates.push(candidate);
    }
    let mut duplicate_name = valid.clone();
    duplicate_name["consumed_result_ids"]["rows"] = json!(id("result", "a"));
    candidates.push(duplicate_name);
    let mut invalid_name = valid.clone();
    invalid_name["consumed_collections"][""] = collection_consumption();
    candidates.push(invalid_name);
    let mut late = valid.clone();
    late["consumed_collections"]["z_late"] = collection_consumption();
    late["consumed_collections"]["z_late"]["reference"]["family_digest"] = json!("bad");
    candidates.push(late);
    for candidate in candidates {
        let before = candidate.clone();
        assert!(
            AssetPayload::parse("materialization", &candidate, limits()).is_err(),
            "{candidate}"
        );
        assert_eq!(candidate, before);
    }
    // Failed siblings did not mutate the reusable valid candidate either.
    assert_eq!(
        AssetPayload::parse("materialization", &valid, limits())
            .unwrap()
            .value()
            .unwrap(),
        valid
    );
}

#[test]
fn compact_collection_scope_and_family_selection_are_part_of_materialization_identity() {
    let original = collection_materialization();
    let base = AssetPayload::parse("materialization", &original, limits())
        .unwrap()
        .record(limits())
        .unwrap();
    for (field, value) in [
        (
            "workflow_id",
            json!(format!("command:r128:{}", "a".repeat(32))),
        ),
        ("run_id", json!(format!("run:r128:{}", "b".repeat(32)))),
        ("producer_task_path", json!("other/template")),
    ] {
        let mut candidate = original.clone();
        candidate["consumed_collections"]["rows"][field] = value;
        let changed = AssetPayload::parse("materialization", &candidate, limits())
            .unwrap()
            .record(limits())
            .unwrap();
        assert_ne!(changed["record_id"], base["record_id"]);
    }
    for (field, value) in [
        (
            "producer_command_id",
            json!(format!("command:r128:{}", "c".repeat(32))),
        ),
        ("output_name", json!("other_column")),
        ("seal_id", json!(id("expansion", "d"))),
        ("family_sequence", json!("13")),
        ("family_digest", json!(format!("sha256:{}", "e".repeat(64)))),
    ] {
        let mut candidate = original.clone();
        candidate["consumed_collections"]["rows"]["reference"][field] = value;
        let changed = AssetPayload::parse("materialization", &candidate, limits())
            .unwrap()
            .record(limits())
            .unwrap();
        assert_ne!(changed["record_id"], base["record_id"]);
    }
    assert!(
        AssetPayload::parse(
            "materialization",
            &original,
            Limits {
                bytes: 16,
                ..limits()
            }
        )
        .is_err()
    );
}
