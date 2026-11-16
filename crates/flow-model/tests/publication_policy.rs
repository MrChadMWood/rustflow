use flow_model::{
    Error, Limits,
    asset::DeploymentScope,
    publication_policy::{
        self, AllowedProducer, CheckRequirement, ProducerEligibility, PublicationMember,
        PublicationMode, PublicationPolicy, ReleaseGroup,
    },
    release::AssetCoordinate,
};
use serde_json::{Value, json};
use std::collections::BTreeMap;

fn limits() -> Limits {
    Limits {
        bytes: 65536,
        depth: 32,
        nodes: 10000,
        integer_digits: 4096,
    }
}
fn id(domain: &str, n: usize) -> String {
    format!("{domain}:sha256:{n:064x}")
}
fn policy() -> PublicationPolicy {
    let coordinates = (1..=2)
        .map(|n| AssetCoordinate {
            asset_key_id: id("asset_key", n),
            scope: DeploymentScope {
                name: vec!["production".to_owned()],
                account_scope: "local".to_owned(),
                resource_scope: "orders".to_owned(),
            },
            partition: None,
        })
        .collect::<Vec<_>>();
    let mut members = coordinates
        .iter()
        .enumerate()
        .map(|(n, coordinate)| PublicationMember {
            coordinate: coordinate.clone(),
            producer_rule: ProducerEligibility::Exact {
                allowed_producers: vec![AllowedProducer {
                    asset_definition_id: id("asset_definition", n + 10),
                    producer_binding_id: id("producer_binding", n + 20),
                }],
            },
        })
        .collect::<Vec<_>>();
    members.sort_by_key(|member| member.coordinate.id(limits()).unwrap());
    let requirements = coordinates
        .iter()
        .enumerate()
        .map(|(n, coordinate)| {
            let coordinate = coordinate.id(limits()).unwrap();
            CheckRequirement {
                name: format!("check-{n}"),
                contract_id: id("contract", 30),
                applies_to: vec![coordinate.clone()],
                subjects: BTreeMap::from([("data".to_owned(), coordinate)]),
            }
        })
        .collect();
    let ids = members
        .iter()
        .map(|member| member.coordinate.id(limits()).unwrap())
        .collect();
    PublicationPolicy {
        kind: publication_policy::KIND.to_owned(),
        revision: "1".to_owned(),
        mode: PublicationMode::NativeJsonResults,
        members,
        requirements,
        release_groups: vec![ReleaseGroup {
            name: "together".to_owned(),
            members: ids,
        }],
    }
}

#[test]
fn same_contract_has_distinct_coordinate_bound_requirement_instances_and_producers() {
    let policy = policy();
    policy.validate(limits()).unwrap();
    assert_eq!(
        policy.requirements[0].contract_id,
        policy.requirements[1].contract_id
    );
    assert_ne!(
        policy.requirements[0].subjects,
        policy.requirements[1].subjects
    );
    let record = policy.record(limits()).unwrap();
    assert_eq!(
        publication_policy::parse_record(&record, limits()).unwrap(),
        policy
    );
    let mut promoted = policy.clone();
    let ProducerEligibility::Exact { allowed_producers } = &mut promoted.members[0].producer_rule
    else {
        unreachable!()
    };
    allowed_producers[0].producer_binding_id = id("producer_binding", 999);
    assert_ne!(
        promoted.record(limits()).unwrap()["record_id"],
        record["record_id"]
    );
}

#[test]
fn wrong_owner_unknown_member_duplicate_instance_and_empty_producer_sets_refuse() {
    let original = policy();
    let mut wrong = original.clone();
    let owner = wrong.requirements[0].applies_to[0].clone();
    let other = wrong
        .members
        .iter()
        .map(|member| member.coordinate.id(limits()).unwrap())
        .find(|id| id != &owner)
        .unwrap();
    wrong.requirements[0]
        .subjects
        .insert("data".to_owned(), other);
    assert_eq!(
        wrong.validate(limits()),
        Err(Error("PUBLICATION_REQUIREMENT_OWNER_MISMATCH"))
    );
    let mut wrong = original.clone();
    wrong.requirements[0]
        .subjects
        .insert("data".to_owned(), id("asset_coordinate", 999));
    assert_eq!(
        wrong.validate(limits()),
        Err(Error("UNDECLARED_PUBLICATION_MEMBER"))
    );
    let mut wrong = original.clone();
    wrong.requirements[1].name = wrong.requirements[0].name.clone();
    assert_eq!(
        wrong.validate(limits()),
        Err(Error("NONCANONICAL_PUBLICATION_REQUIREMENTS"))
    );
    let mut wrong = original.clone();
    wrong.members[0].producer_rule = ProducerEligibility::Exact {
        allowed_producers: vec![],
    };
    assert_eq!(
        wrong.validate(limits()),
        Err(Error("NONCANONICAL_PUBLICATION_PRODUCERS"))
    );
    assert_eq!(original, policy());
}

#[test]
fn declarations_cannot_supply_activation_unknown_modes_or_nullable_defaults() {
    for input in [json!(null), json!([]), json!(1)] {
        let before = input.clone();
        assert!(PublicationPolicy::parse(&input, limits()).is_err());
        assert_eq!(input, before);
    }
    let original = serde_json::to_value(policy()).unwrap();
    for mutation in [
        "activated",
        "mode",
        "late-producer",
        "missing-partition",
        "null-subjects",
    ] {
        let mut input = original.clone();
        match mutation {
            "activated" => input["activated"] = true.into(),
            "mode" => input["mode"] = "PROVIDER_ATOMIC".into(),
            "late-producer" => {
                input["members"][1]["producer_rule"]["allowed_producers"][0]["trusted"] =
                    true.into()
            }
            "missing-partition" => {
                input["members"][0]["coordinate"]
                    .as_object_mut()
                    .unwrap()
                    .remove("partition");
            }
            _ => input["requirements"][0]["subjects"] = Value::Null,
        }
        let before = input.clone();
        assert!(
            PublicationPolicy::parse(&input, limits()).is_err(),
            "{mutation}"
        );
        assert_eq!(input, before);
    }
}

#[test]
fn routine_source_run_rule_has_no_execution_version_pins_and_missing_rule_is_not_a_grant() {
    let mut policy = policy();
    for member in &mut policy.members {
        *member = PublicationMember::native_source_runs(member.coordinate.clone());
    }
    let record = policy.record(limits()).unwrap();
    assert_eq!(
        publication_policy::parse_record(&record, limits()).unwrap(),
        policy
    );
    let mut missing = serde_json::to_value(&policy).unwrap();
    missing["members"][0]
        .as_object_mut()
        .unwrap()
        .remove("producer_rule");
    assert!(PublicationPolicy::parse(&missing, limits()).is_err());
}
