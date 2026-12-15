use flow_model::{
    Error, Limits,
    asset::AssetPayload,
    partition::{
        MappingChainQuery, MappingDeclaration, MappingQuery, PartitionSubset, PinnedSpace,
    },
};
use serde_json::{Value, json};

fn limits() -> Limits {
    Limits {
        bytes: 16384,
        nodes: 4096,
        depth: 32,
        integer_digits: 64,
    }
}
fn space(values: &[&str]) -> PinnedSpace {
    let payload = json!({"axes":["key"],"members":values.iter().map(|key|json!({"key":{"tag":"text","value":key}})).collect::<Vec<_>>()});
    let record = AssetPayload::parse("partition_space", &payload, limits())
        .unwrap()
        .record(limits())
        .unwrap();
    PinnedSpace::from_record(&record, limits()).unwrap()
}
fn request(source: &PinnedSpace, target: &PinnedSpace) -> Value {
    json!({"direction":"FORWARD","source_space_revision_id":source.id(),"target_space_revision_id":target.id(),"pairs":[[0,0],[1,0]],"member_indices":[1]})
}

#[test]
fn all_upstream_uses_exact_domains_and_never_expands_the_relation_product() {
    let source = space(&["a", "d"]);
    let keys: Vec<_> = (0..200).map(|index| format!("key-{index:03}")).collect();
    let target = space(&keys.iter().map(String::as_str).collect::<Vec<_>>());
    let payload = json!({
        "policy": "ALL",
        "source_space_revision_id": source.id(),
        "target_space_revision_id": target.id(),
    });
    let record = AssetPayload::parse("partition_mapping", &payload, limits())
        .unwrap()
        .record(limits())
        .unwrap();
    assert_eq!(record["payload"], payload);
    let mapping = MappingDeclaration::parse(&payload, limits()).unwrap();
    let anchors =
        PartitionSubset::new(&target, &(0..keys.len()).collect::<Vec<_>>(), limits()).unwrap();
    let mut work = 0;
    let selected = mapping
        .all_upstream(&source, &target, &anchors, 2, limits(), &mut |n| {
            work += n;
            Ok(())
        })
        .unwrap();
    assert_eq!(selected.member_indices(), &[0, 1]);
    assert!(work < 320, "All formed or walked explicit pairs: {work}");
    assert!(matches!(
        mapping.all_upstream(&source, &target, &anchors, 1, limits(), &mut |_| Ok(())),
        Err(Error("RESOURCE_LIMIT"))
    ));
    assert!(matches!(
        mapping.all_upstream(
            &space(&["b", "d"]),
            &target,
            &anchors,
            2,
            limits(),
            &mut |_| Ok(())
        ),
        Err(Error("PARTITION_SPACE_REVISION_MISMATCH"))
    ));
    assert!(matches!(
        mapping.resolve(&source, &target, limits(), &mut |_| Ok(())),
        Err(Error("PARTITION_MAPPING_REQUIRES_ALL_SELECTION"))
    ));
    let mut crossed = payload;
    crossed["pairs"] = json!([]);
    assert!(MappingDeclaration::parse(&crossed, limits()).is_err());
}

#[test]
fn registered_chain_admits_the_whole_envelope_and_each_refusing_charge() {
    let id = format!("partition_mapping:sha256:{}", "a".repeat(64));
    let input =
        json!({"mapping_relation_ids":[id,id],"direction":"INVERSE","member_indices":[0,1]});
    let mut charges = Vec::new();
    let query = MappingChainQuery::parse(&input, limits(), &mut |n| {
        charges.push(n);
        Ok(())
    })
    .unwrap();
    assert_eq!(
        query.relation_ids().collect::<Vec<_>>(),
        vec![id.as_str(), id.as_str()]
    );
    let exact = Limits {
        bytes: flow_model::identity::canonical(&input, limits())
            .unwrap()
            .len(),
        nodes: 8,
        depth: 2,
        ..limits()
    };
    MappingChainQuery::parse(&input, exact, &mut |_| Ok(())).unwrap();
    for small in [
        Limits {
            bytes: exact.bytes - 1,
            ..exact
        },
        Limits { nodes: 7, ..exact },
        Limits { depth: 1, ..exact },
    ] {
        assert!(matches!(
            MappingChainQuery::parse(&input, small, &mut |_| Ok(())),
            Err(Error("RESOURCE_LIMIT"))
        ));
    }
    for denied in 0..charges.len() {
        let mut at = 0;
        assert!(matches!(
            MappingChainQuery::parse(&input, limits(), &mut |_| {
                at += 1;
                if at - 1 == denied {
                    Err(Error("RESOURCE_LIMIT"))
                } else {
                    Ok(())
                }
            }),
            Err(Error("RESOURCE_LIMIT"))
        ));
    }
    assert_eq!(input["member_indices"], json!([0, 1]));
}

#[test]
fn malformed_chain_candidates_never_mutate_or_substitute_fields() {
    let id = format!("partition_mapping:sha256:{}", "b".repeat(64));
    let valid = json!({"mapping_relation_ids":[id],"direction":"FORWARD","member_indices":[0]});
    let mut invalid = vec![Value::Null, json!([]), json!(true)];
    for field in ["mapping_relation_ids", "direction", "member_indices"] {
        let mut absent = valid.clone();
        absent.as_object_mut().unwrap().remove(field);
        invalid.push(absent);
        let mut null = valid.clone();
        null[field] = Value::Null;
        invalid.push(null);
    }
    for ids in [
        json!([]),
        json!([id, null]),
        json!([id, "not-an-id"]),
        json!([id, {}]),
    ] {
        let mut candidate = valid.clone();
        candidate["mapping_relation_ids"] = ids;
        invalid.push(candidate);
    }
    for members in [
        json!([0, 0]),
        json!([1, 0]),
        json!([0, -1]),
        json!([0, true]),
        json!([0, {}]),
    ] {
        let mut candidate = valid.clone();
        candidate["member_indices"] = members;
        invalid.push(candidate);
    }
    for field in ["mapping_relation_id", "pairs", "source_space_revision_id"] {
        let mut candidate = valid.clone();
        candidate[field] = json!(id);
        invalid.push(candidate);
    }
    for candidate in invalid {
        let before = candidate.clone();
        assert!(
            MappingChainQuery::parse(&candidate, limits(), &mut |_| Ok(())).is_err(),
            "{candidate}"
        );
        assert_eq!(candidate, before);
    }
    let space = space(&["one"]);
    let mut outside = valid;
    outside["member_indices"] = json!([1]);
    let query = MappingChainQuery::parse(&outside, limits(), &mut |_| Ok(())).unwrap();
    assert_eq!(
        query.selection(&space, limits(), &mut |_| Ok(())),
        Err(Error("PARTITION_NOT_IN_SPACE"))
    );
}

#[test]
fn mapping_declaration_is_not_membership_authority_until_resolved() {
    let source = space(&["a", "b"]);
    let target = space(&["all"]);
    let payload = json!({"source_space_revision_id":source.id(),"target_space_revision_id":target.id(),"pairs":[[0,0],[1,0]]});
    let declaration = MappingDeclaration::parse(&payload, limits()).unwrap();
    assert_eq!(
        declaration
            .resolve(&source, &target, limits(), &mut |_| Ok(()))
            .unwrap()
            .pairs(),
        &[(0, 0), (1, 0)]
    );
    let mut late = payload.clone();
    late["pairs"][1][0] = json!(2);
    let portable = MappingDeclaration::parse(&late, limits()).unwrap();
    assert_eq!(
        portable
            .resolve(&source, &target, limits(), &mut |_| Ok(()))
            .err(),
        Some(Error("PARTITION_NOT_IN_SPACE"))
    );
    let mut malformed = vec![Value::Null, json!([]), json!(true)];
    for name in [
        "source_space_revision_id",
        "target_space_revision_id",
        "pairs",
    ] {
        let mut missing = payload.clone();
        missing.as_object_mut().unwrap().remove(name);
        malformed.push(missing);
        let mut null = payload.clone();
        null[name] = Value::Null;
        malformed.push(null);
    }
    for pairs in [
        json!([[0, 0], [0, 0]]),
        json!([[1, 0], [0, 0]]),
        json!([[0, 0], [1, true]]),
        json!([[0, 0], [1, -1]]),
        json!([[0, 0], [1, 0.5]]),
        json!([[0, 0], [1, 9007199254740992u64]]),
    ] {
        let mut bad = payload.clone();
        bad["pairs"] = pairs;
        malformed.push(bad);
    }
    for candidate in malformed {
        let before = candidate.clone();
        assert!(
            MappingDeclaration::parse(&candidate, limits()).is_err(),
            "{candidate}"
        );
        assert_eq!(candidate, before);
    }
}

#[test]
fn retained_declaration_and_selection_have_one_borrowed_aggregate_query_boundary() {
    let source = space(&["a", "b"]);
    let target = space(&["all"]);
    let full = request(&source, &target);
    let payload = json!({"source_space_revision_id":source.id(),"target_space_revision_id":target.id(),"pairs":full["pairs"]});
    let record = AssetPayload::parse("partition_mapping", &payload, limits())
        .unwrap()
        .record(limits())
        .unwrap();
    let registered = json!({"mapping_relation_id":record["record_id"],"direction":"FORWARD","member_indices":[1]});
    let exact = Limits {
        bytes: flow_model::identity::canonical(&full, limits())
            .unwrap()
            .len(),
        nodes: 13,
        depth: 3,
        ..limits()
    };
    let query =
        MappingQuery::from_declaration(&registered, &payload, exact, &mut |_| Ok(())).unwrap();
    let original = MappingQuery::parse(&full, exact, &mut |_| Ok(()))
        .unwrap()
        .resolve(&source, &target, exact, &mut |_| Ok(()))
        .unwrap();
    assert_eq!(
        query
            .resolve(&source, &target, exact, &mut |_| Ok(()))
            .unwrap(),
        original
    );
    for short in [
        Limits {
            bytes: exact.bytes - 1,
            ..exact
        },
        Limits { nodes: 12, ..exact },
        Limits { depth: 2, ..exact },
    ] {
        assert!(matches!(
            MappingQuery::from_declaration(&registered, &payload, short, &mut |_| Ok(())),
            Err(Error("RESOURCE_LIMIT"))
        ));
    }
    for (field, value) in [
        ("mapping_relation_id", Value::Null),
        ("direction", Value::Null),
        ("member_indices", Value::Null),
        ("member_indices", json!([false])),
    ] {
        let mut bad = registered.clone();
        bad[field] = value;
        assert!(MappingQuery::from_declaration(&bad, &payload, limits(), &mut |_| Ok(())).is_err());
    }
    let mut extra = registered.clone();
    extra["pairs"] = json!([[0, 0]]);
    assert!(MappingQuery::from_declaration(&extra, &payload, limits(), &mut |_| Ok(())).is_err());
    let mut costs = Vec::new();
    MappingQuery::from_declaration(&registered, &payload, limits(), &mut |n| {
        costs.push(n);
        Ok(())
    })
    .unwrap();
    for denied in 0..costs.len() {
        let mut calls = 0;
        assert!(matches!(
            MappingQuery::from_declaration(&registered, &payload, limits(), &mut |_| {
                let current = calls;
                calls += 1;
                if current == denied {
                    Err(Error("RESOURCE_LIMIT"))
                } else {
                    Ok(())
                }
            }),
            Err(Error("RESOURCE_LIMIT"))
        ));
    }
}

#[test]
fn borrowed_query_admission_has_exact_aggregate_bounds_before_resolution() {
    let source = space(&["a", "b"]);
    let target = space(&["all"]);
    let raw = request(&source, &target);
    let exact = Limits {
        bytes: flow_model::identity::canonical(&raw, limits())
            .unwrap()
            .len(),
        nodes: 13,
        depth: 3,
        ..limits()
    };
    let query = MappingQuery::parse(&raw, exact, &mut |_| Ok(())).unwrap();
    let (relation, selected) = query
        .resolve(&source, &target, exact, &mut |_| Ok(()))
        .unwrap();
    assert_eq!(relation.pairs(), &[(0, 0), (1, 0)]);
    assert_eq!(selected.member_indices(), &[1]);
    for short in [
        Limits {
            bytes: exact.bytes - 1,
            ..exact
        },
        Limits { nodes: 12, ..exact },
        Limits { depth: 2, ..exact },
    ] {
        assert!(matches!(
            MappingQuery::parse(&raw, short, &mut |_| Ok(())),
            Err(Error("RESOURCE_LIMIT"))
        ));
    }
    let replacement = space(&["x", "y"]);
    assert_eq!(
        query
            .resolve(&replacement, &target, limits(), &mut |_| Ok(()))
            .err(),
        Some(Error("PARTITION_SPACE_REVISION_MISMATCH"))
    );
}

#[test]
fn direct_query_malformed_late_values_never_mutate_the_public_candidate() {
    let source = space(&["a", "b"]);
    let target = space(&["all"]);
    let good = request(&source, &target);
    let mut malformed = vec![json!(null), json!(true), json!([]), json!("map")];
    for name in [
        "direction",
        "source_space_revision_id",
        "target_space_revision_id",
        "pairs",
        "member_indices",
    ] {
        let mut missing = good.clone();
        missing.as_object_mut().unwrap().remove(name);
        malformed.push(missing);
        let mut null = good.clone();
        null[name] = Value::Null;
        malformed.push(null);
    }
    let mut extra = good.clone();
    extra["unknown"] = json!(true);
    malformed.push(extra);
    for bad in [
        json!(true),
        json!("1"),
        json!(-1),
        json!(0.5),
        json!(9007199254740992u64),
        json!({"nested":[0]}),
    ] {
        let mut late_pair = good.clone();
        late_pair["pairs"][1][1] = bad.clone();
        malformed.push(late_pair);
        let mut late_member = good.clone();
        late_member["member_indices"] = json!([0, bad]);
        malformed.push(late_member);
    }
    for candidate in malformed {
        let before = candidate.clone();
        assert!(
            MappingQuery::parse(&candidate, limits(), &mut |_| Ok(())).is_err(),
            "{candidate}"
        );
        assert_eq!(candidate, before);
    }
    assert!(MappingQuery::parse(&good, limits(), &mut |_| Ok(())).is_ok());
}

#[test]
fn query_parse_and_resolution_inherit_every_refusing_meter_boundary() {
    let source = space(&["a", "b"]);
    let target = space(&["all"]);
    let raw = request(&source, &target);
    let mut parse_calls = 0;
    let query = MappingQuery::parse(&raw, limits(), &mut |_| {
        parse_calls += 1;
        Ok(())
    })
    .unwrap();
    for denied in 0..parse_calls {
        let mut calls = 0;
        assert!(matches!(
            MappingQuery::parse(&raw, limits(), &mut |_| {
                let current = calls;
                calls += 1;
                if current == denied {
                    Err(Error("RESOURCE_LIMIT"))
                } else {
                    Ok(())
                }
            }),
            Err(Error("RESOURCE_LIMIT"))
        ));
    }
    let mut resolve_calls = 0;
    query
        .resolve(&source, &target, limits(), &mut |_| {
            resolve_calls += 1;
            Ok(())
        })
        .unwrap();
    for denied in 0..resolve_calls {
        let mut calls = 0;
        assert_eq!(
            query
                .resolve(&source, &target, limits(), &mut |_| {
                    let current = calls;
                    calls += 1;
                    if current == denied {
                        Err(Error("RESOURCE_LIMIT"))
                    } else {
                        Ok(())
                    }
                })
                .err(),
            Some(Error("RESOURCE_LIMIT"))
        );
    }
}
