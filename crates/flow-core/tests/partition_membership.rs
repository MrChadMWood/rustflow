use flow_core::partition::validate_membership_successor;
use flow_model::{
    Error, Limits,
    asset::AssetPayload,
    partition::membership::{
        AxisValueType, CanonicalAxisSet, MembershipRevision, PinnedMembership,
    },
};
use serde_json::{Value, json};
use std::collections::BTreeSet;

fn limits() -> Limits {
    Limits {
        bytes: 65536,
        nodes: 100000,
        depth: 32,
        integer_digits: 64,
    }
}
fn text(s: &str) -> Value {
    json!({"tag":"text","value":s})
}
fn revision(active: &[String], retired: &[String], previous: Option<String>) -> MembershipRevision {
    MembershipRevision {
        axis: "tenant".into(),
        value_type: AxisValueType::Text,
        previous_revision_id: previous,
        active_values: active.iter().map(|s| text(s)).collect(),
        retired_values: retired.iter().map(|s| text(s)).collect(),
    }
}
fn pinned(value: MembershipRevision) -> PinnedMembership {
    PinnedMembership::from_record(
        &AssetPayload::Membership(value).record(limits()).unwrap(),
        limits(),
    )
    .unwrap()
}

#[test]
fn membership_continuity_matches_an_independent_set_oracle_with_branching_states() {
    let names = (0..8).map(|n| format!("tenant{n:02}")).collect::<Vec<_>>();
    let mut random = 5u64;
    for _ in 0..64 {
        let mut next = || {
            random = random.wrapping_mul(6364136223846793005).wrapping_add(1);
            random >> 32
        };
        let old_active = names[..5]
            .iter()
            .filter(|_| next() % 2 == 0)
            .cloned()
            .collect::<Vec<_>>();
        let old_retired = names[..5]
            .iter()
            .filter(|s| !old_active.contains(s))
            .cloned()
            .collect::<Vec<_>>();
        let previous = pinned(revision(&old_active, &old_retired, None));
        let included = names
            .iter()
            .filter(|_| next() % 3 != 0)
            .cloned()
            .collect::<Vec<_>>();
        let active = included
            .iter()
            .filter(|_| next() % 2 == 0)
            .cloned()
            .collect::<Vec<_>>();
        let retired = included
            .iter()
            .filter(|s| !active.contains(s))
            .cloned()
            .collect::<Vec<_>>();
        let current = revision(&active, &retired, Some(previous.id().into()));
        let old = old_active
            .iter()
            .chain(&old_retired)
            .collect::<BTreeSet<_>>();
        let known = active.iter().chain(&retired).collect::<BTreeSet<_>>();
        let expected = old.is_subset(&known);
        let mut budget = 100000usize;
        let result = validate_membership_successor(&current, Some(&previous), limits(), &mut |n| {
            budget = budget.checked_sub(n).ok_or(Error("RESOURCE_LIMIT"))?;
            Ok(())
        });
        assert_eq!(result.is_ok(), expected);
        if !expected {
            assert_eq!(result, Err(Error("PARTITION_MEMBERSHIP_HISTORY_LOST")));
        }
    }
    let previous = pinned(revision(&["a".into()], ["b".into()].as_slice(), None));
    for current in [
        revision(&["a".into(), "b".into()], &[], Some(previous.id().into())),
        revision(
            &["a".into(), "c".into()],
            &["b".into()],
            Some(previous.id().into()),
        ),
    ] {
        validate_membership_successor(&current, Some(&previous), limits(), &mut |_| Ok(()))
            .unwrap();
    }
}

#[test]
fn every_transition_work_refusal_leaves_the_public_revision_unchanged() {
    let previous = pinned(revision(
        &["a".into(), "b".into()],
        &["retired".into()],
        None,
    ));
    let current = revision(
        &["a".into(), "c".into()],
        &["b".into(), "retired".into()],
        Some(previous.id().into()),
    );
    let original = current.clone();
    let mut charges = Vec::new();
    validate_membership_successor(&current, Some(&previous), limits(), &mut |n| {
        charges.push(n);
        Ok(())
    })
    .unwrap();
    let total = charges.iter().sum::<usize>();
    for allowed in [total, total - 1, 0] {
        let mut remaining = allowed;
        let result = validate_membership_successor(&current, Some(&previous), limits(), &mut |n| {
            remaining = remaining.checked_sub(n).ok_or(Error("RESOURCE_LIMIT"))?;
            Ok(())
        });
        assert_eq!(result.is_ok(), allowed == total);
        if allowed != total {
            assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
        }
        assert_eq!(current, original);
    }
    for denied in 0..charges.len() {
        let mut at = 0;
        let result =
            validate_membership_successor(&current, Some(&previous), limits(), &mut |_| {
                let here = at;
                at += 1;
                if here == denied {
                    Err(Error("RESOURCE_LIMIT"))
                } else {
                    Ok(())
                }
            });
        assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
        assert_eq!(current, original);
    }
}

#[test]
fn canonical_axis_sets_bound_the_whole_representation_and_reject_malformed_scalars() {
    let values = vec![text("a"), text("b")];
    let exact = Limits {
        bytes: flow_model::identity::canonical(&json!(values), limits())
            .unwrap()
            .len(),
        nodes: 7,
        depth: 2,
        ..limits()
    };
    let set =
        CanonicalAxisSet::prepare(AxisValueType::Text, &values, exact, &mut |_| Ok(())).unwrap();
    assert!(set.contains(&text("a"), limits(), &mut |_| Ok(())).unwrap());
    for small in [
        Limits {
            bytes: exact.bytes - 1,
            ..exact
        },
        Limits { nodes: 6, ..exact },
        Limits { depth: 1, ..exact },
    ] {
        assert!(matches!(
            CanonicalAxisSet::prepare(AxisValueType::Text, &values, small, &mut |_| Ok(())),
            Err(Error("RESOURCE_LIMIT"))
        ));
    }
    for candidate in [
        json!({"tag":"bool","value":true}),
        json!({"tag":"int","decimal":"1"}),
        json!({"tag":"null"}),
        json!({"tag":"text","value":[]}),
        json!({"tag":"text","value":"a","unknown":null}),
    ] {
        assert!(
            CanonicalAxisSet::prepare(AxisValueType::Text, &[candidate], limits(), &mut |_| Ok(()))
                .is_err()
        );
    }
    assert!(
        CanonicalAxisSet::prepare(
            AxisValueType::Int,
            &[json!({"tag":"bool","value":true})],
            limits(),
            &mut |_| Ok(())
        )
        .is_err()
    );
}

#[test]
fn typed_space_extension_preserves_old_payloads_and_rejects_null_empty_or_unknown_axes() {
    let old = json!({"axes":["tenant"],"members":[{"tenant":{"tag":"text","value":"a"}}]});
    let parsed = AssetPayload::parse("partition_space", &old, limits()).unwrap();
    assert_eq!(parsed.value().unwrap(), old);
    for defs in [
        Value::Null,
        json!({}),
        json!({"missing":{"kind":"STATIC","value_type":"TEXT","values":[text("a")]}}),
    ] {
        let mut bad = old.clone();
        bad["axis_definitions"] = defs;
        assert!(AssetPayload::parse("partition_space", &bad, limits()).is_err());
    }
    let mut typed = old.clone();
    typed["axis_definitions"] =
        json!({"tenant":{"kind":"STATIC","value_type":"TEXT","values":[text("a"),text("unused")]}});
    let typed = AssetPayload::parse("partition_space", &typed, limits())
        .unwrap()
        .record(limits())
        .unwrap();
    assert_ne!(
        typed["record_id"],
        parsed.record(limits()).unwrap()["record_id"]
    );
}

#[test]
fn bool_int_memberships_and_complete_dto_bounds_are_independent_of_work() {
    let boolean = MembershipRevision {
        axis: "enabled".into(),
        value_type: AxisValueType::Bool,
        previous_revision_id: None,
        active_values: vec![
            json!({"tag":"bool","value":false}),
            json!({"tag":"bool","value":true}),
        ],
        retired_values: vec![],
    };
    validate_membership_successor(&boolean, None, limits(), &mut |_| Ok(())).unwrap();
    let previous = pinned(MembershipRevision {
        axis: "number".into(),
        value_type: AxisValueType::Int,
        previous_revision_id: None,
        active_values: vec![json!({"tag":"int","decimal":"1"})],
        retired_values: vec![],
    });
    let integer = MembershipRevision {
        axis: "number".into(),
        value_type: AxisValueType::Int,
        previous_revision_id: Some(previous.id().into()),
        active_values: vec![json!({"tag":"int","decimal":"2"})],
        retired_values: vec![json!({"tag":"int","decimal":"1"})],
    };
    validate_membership_successor(&integer, Some(&previous), limits(), &mut |_| Ok(())).unwrap();
    let current = revision(&["a".into()], &["b".into()], None);
    let wire = serde_json::to_value(&current).unwrap();
    let exact = Limits {
        bytes: flow_model::identity::canonical(&wire, limits())
            .unwrap()
            .len(),
        nodes: 12,
        depth: 3,
        ..limits()
    };
    current.validate(exact).unwrap();
    validate_membership_successor(&current, None, exact, &mut |_| Ok(())).unwrap();
    for small in [
        Limits {
            bytes: exact.bytes - 1,
            ..exact
        },
        Limits { nodes: 11, ..exact },
        Limits { depth: 2, ..exact },
    ] {
        let unchanged = current.clone();
        assert_eq!(current.validate(small), Err(Error("RESOURCE_LIMIT")));
        assert_eq!(
            validate_membership_successor(&current, None, small, &mut |_| Ok(())),
            Err(Error("RESOURCE_LIMIT"))
        );
        assert_eq!(current, unchanged);
    }
    for value in [
        json!({"tag":"int","decimal":"01"}),
        json!({"tag":"int","decimal":"-0"}),
        json!({"tag":"int","decimal":{}}),
        json!({"tag":"int","decimal":"1","unknown":[]}),
    ] {
        let candidate = MembershipRevision {
            active_values: vec![value],
            retired_values: vec![],
            previous_revision_id: None,
            ..integer.clone()
        };
        let unchanged = candidate.clone();
        assert!(
            validate_membership_successor(&candidate, None, limits(), &mut |_| Ok(())).is_err()
        );
        assert_eq!(candidate, unchanged);
    }
}
