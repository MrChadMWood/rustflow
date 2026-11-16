use flow_model::{
    Error, Limits,
    asset::PartitionCoordinate,
    identity,
    release::{self, AssetCoordinate, PublicationNode, PublicationRoot, PublishedBinding},
};
use serde_json::{Value, json};
use std::collections::BTreeMap;

fn limits() -> Limits {
    Limits {
        bytes: 65536,
        depth: 32,
        nodes: 4096,
        integer_digits: 4096,
    }
}
fn vectors() -> Value {
    serde_json::from_str(include_str!(
        "../../../contracts/candidate_map/vectors-v1.json"
    ))
    .unwrap()
}
fn leaf() -> PublicationNode {
    let vectors = vectors();
    PublicationNode::Leaf {
        binding: PublishedBinding {
            coordinate: serde_json::from_value(vectors["coordinate"].clone()).unwrap(),
            asset_binding_id: vectors["binding_ids"]["asset_binding_id"]
                .as_str()
                .unwrap()
                .to_owned(),
            materialization_id: vectors["binding_ids"]["materialization_id"]
                .as_str()
                .unwrap()
                .to_owned(),
            result_id: vectors["binding_ids"]["result_id"]
                .as_str()
                .unwrap()
                .to_owned(),
        },
    }
}
fn reseal(record: &mut Value) {
    record["record_id"] = identity::content_id(
        record["record_type"].as_str().unwrap(),
        &record["payload"],
        limits(),
    )
    .unwrap()
    .into();
}

#[test]
fn independent_coordinate_key_and_empty_singleton_root_goldens_are_exact() {
    let vectors = vectors();
    let coordinate: AssetCoordinate =
        serde_json::from_value(vectors["coordinate"].clone()).unwrap();
    assert_eq!(
        identity::hex(&coordinate.key(limits()).unwrap()),
        vectors["key_hex"]
    );
    assert_eq!(coordinate.id(limits()).unwrap(), vectors["coordinate_id"]);
    assert_eq!(leaf().id(limits()).unwrap(), vectors["leaf_id"]);
    let empty = PublicationRoot::empty();
    assert_eq!(empty.id(limits()).unwrap(), vectors["empty_root_id"]);
    let singleton = PublicationRoot {
        format: release::FORMAT.to_owned(),
        node_id: Some(leaf().id(limits()).unwrap()),
        entry_count: "1".to_owned(),
    };
    assert_eq!(
        singleton.id(limits()).unwrap(),
        vectors["singleton_root_id"]
    );
    assert_eq!(
        release::parse_root(&singleton.record(limits()).unwrap(), limits()).unwrap(),
        singleton
    );
    let payload = serde_json::to_value(empty).unwrap();
    assert_ne!(
        identity::content_id("publication_root", &payload, limits()).unwrap(),
        identity::content_id("candidate", &payload, limits()).unwrap()
    );
}

#[test]
fn coordinate_key_fields_are_injective_prefix_free_and_preserve_partition_null() {
    let original: AssetCoordinate =
        serde_json::from_value(vectors()["coordinate"].clone()).unwrap();
    let mut cases = vec![original.clone()];
    for name in ["orders_other", "orders\u{00e9}", "orders-more"] {
        let mut changed = original.clone();
        changed.scope.resource_scope = name.to_owned();
        cases.push(changed);
    }
    let mut partitioned = original.clone();
    partitioned.partition = Some(PartitionCoordinate {
        space_revision_id: "partition_space:sha256:".to_owned() + &"5".repeat(64),
        values: BTreeMap::from([("day".to_owned(), json!({"tag":"null"}))]),
    });
    cases.push(partitioned);
    let keys = cases
        .iter()
        .map(|coordinate| coordinate.key(limits()).unwrap())
        .collect::<Vec<_>>();
    for (i, key) in keys.iter().enumerate() {
        for (j, other) in keys.iter().enumerate() {
            if i != j {
                assert!(!key.starts_with(other));
                assert!(release::first_difference(key, other).unwrap().is_some());
            }
        }
    }
}

#[test]
fn branch_children_counts_padding_and_direction_are_not_shape_only_testimonials() {
    let left = leaf();
    let mut right = leaf();
    let PublicationNode::Leaf { binding } = &mut right else {
        unreachable!()
    };
    binding.coordinate.scope.resource_scope = "archive".to_owned();
    let (left_key, _) = left.prefix(limits()).unwrap();
    let (right_key, _) = right.prefix(limits()).unwrap();
    let bit = release::first_difference(&left_key, &right_key)
        .unwrap()
        .unwrap();
    let (zero, one) = if release::bit_at(&left_key, bit).unwrap() {
        (&right, &left)
    } else {
        (&left, &right)
    };
    let branch = PublicationNode::Branch {
        bit,
        prefix_hex: identity::hex(&release::prefix(&left_key, bit).unwrap()),
        zero: zero.id(limits()).unwrap(),
        one: one.id(limits()).unwrap(),
        entries: "2".to_owned(),
    };
    branch.validate_children(zero, one, limits()).unwrap();
    let mut wrong = branch.clone();
    if let PublicationNode::Branch { zero, one, .. } = &mut wrong {
        std::mem::swap(zero, one);
    }
    assert_eq!(
        wrong.validate_children(one, zero, limits()),
        Err(Error("NONCANONICAL_PUBLICATION_NODE"))
    );
    let mut wrong = branch.clone();
    if let PublicationNode::Branch { entries, .. } = &mut wrong {
        *entries = "3".to_owned();
    }
    assert_eq!(
        wrong.validate_children(zero, one, limits()),
        Err(Error("PUBLICATION_COUNT_MISMATCH"))
    );
    let bad_padding = PublicationNode::Branch {
        bit: 1,
        prefix_hex: "01".to_owned(),
        zero: zero.id(limits()).unwrap(),
        one: one.id(limits()).unwrap(),
        entries: "2".to_owned(),
    };
    assert_eq!(
        bad_padding.validate(limits()),
        Err(Error("INVALID_RADIX_PREFIX"))
    );
}

#[test]
fn primitive_missing_null_unknown_and_rehashed_nested_records_refuse_without_mutation() {
    for record in [json!(null), json!(1), json!([]), json!({})] {
        let before = record.clone();
        assert!(release::validate_record(&record, limits()).is_err());
        assert_eq!(record, before);
    }
    let mut missing = leaf().record(limits()).unwrap();
    missing["payload"]["binding"]["coordinate"]
        .as_object_mut()
        .unwrap()
        .remove("partition");
    reseal(&mut missing);
    assert_eq!(
        release::parse_node(&missing, limits()),
        Err(Error("NONCANONICAL_PUBLICATION_RECORD"))
    );
    let mut unknown = PublicationRoot::empty().record(limits()).unwrap();
    unknown["payload"]["parent_event"] = Value::Null;
    reseal(&mut unknown);
    assert!(release::parse_root(&unknown, limits()).is_err());
    let mut missing = PublicationRoot::empty().record(limits()).unwrap();
    missing["payload"]
        .as_object_mut()
        .unwrap()
        .remove("node_id");
    reseal(&mut missing);
    assert_eq!(
        release::parse_root(&missing, limits()),
        Err(Error("NONCANONICAL_PUBLICATION_RECORD"))
    );
    let record = leaf().record(limits()).unwrap();
    let bytes = identity::canonical(&record, limits()).unwrap().len();
    assert!(
        release::parse_node(
            &record,
            Limits {
                bytes: bytes - 1,
                ..limits()
            }
        )
        .is_err()
    );
    assert_eq!(
        release::parse_node(&record, Limits { bytes, ..limits() }).unwrap(),
        leaf()
    );
}
