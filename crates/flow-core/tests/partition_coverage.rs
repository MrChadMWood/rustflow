use flow_core::partition::coverage::assess;
use flow_model::{
    Error, Limits,
    asset::{AssetPayload, DeploymentScope, PartitionCoordinate},
    partition::{PinnedSpace, coverage::CoverageRequest},
    release::{AssetCoordinate, PublishedBinding},
};
use serde_json::{Value, json};

fn limits() -> Limits {
    Limits {
        bytes: 65536,
        nodes: 100000,
        depth: 32,
        integer_digits: 64,
    }
}
fn space(names: &[&str]) -> PinnedSpace {
    let record=AssetPayload::parse("partition_space",&json!({"axes":["tenant"],"members":names.iter().map(|s|json!({"tenant":{"tag":"text","value":s}})).collect::<Vec<_>>()}),limits()).unwrap().record(limits()).unwrap();
    PinnedSpace::from_record(&record, limits()).unwrap()
}
fn scope() -> DeploymentScope {
    DeploymentScope {
        name: vec!["local".into()],
        account_scope: "local".into(),
        resource_scope: "local".into(),
    }
}
fn id(kind: &str, n: usize) -> String {
    format!("{kind}:sha256:{n:064x}")
}
fn binding(space: &PinnedSpace, index: usize, n: usize) -> PublishedBinding {
    PublishedBinding {
        coordinate: AssetCoordinate {
            asset_key_id: id("asset_key", 1),
            scope: scope(),
            partition: Some(PartitionCoordinate {
                space_revision_id: space.id().into(),
                values: space.space().members[index].clone(),
            }),
        },
        asset_binding_id: id("asset_binding", n),
        materialization_id: id("materialization", n),
        result_id: id("result", 42),
    }
}

#[test]
fn exact_coverage_matches_independent_membership_oracle_without_result_substitution() {
    let old = space(&["a", "b"]);
    let new = space(&["a", "b", "c"]);
    let mut random = 17u64;
    for _ in 0..64 {
        let mut bindings = Vec::new();
        for index in 0..new.len() {
            random = random.wrapping_mul(6364136223846793005).wrapping_add(1);
            if (random >> 32).is_multiple_of(2) {
                bindings.push(binding(&new, index, index + 1));
            }
        }
        bindings.push(binding(&old, 0, 10));
        bindings.push(binding(&old, 1, 11));
        let mut unpartitioned = binding(&new, 0, 12);
        unpartitioned.coordinate.partition = None;
        bindings.push(unpartitioned);
        let mut wrong_scope = binding(&new, 0, 13);
        wrong_scope.coordinate.scope.name = vec!["other".into()];
        bindings.push(wrong_scope);
        let result = assess(
            &new,
            &id("asset_key", 1),
            &scope(),
            bindings.iter(),
            &mut |_| Ok(()),
        )
        .unwrap();
        let expected = (0..new.len())
            .filter(|index| {
                bindings.iter().any(|b| {
                    b.coordinate.asset_key_id == id("asset_key", 1)
                        && b.coordinate.scope == scope()
                        && b.coordinate.partition.as_ref().is_some_and(|p| {
                            p.space_revision_id == new.id()
                                && p.values == new.space().members[*index]
                        })
                })
            })
            .collect::<Vec<_>>();
        assert_eq!(
            result.covered.iter().map(|(i, _)| *i).collect::<Vec<_>>(),
            expected
        );
        assert_eq!(
            result.missing,
            (0..new.len())
                .filter(|i| !expected.contains(i))
                .collect::<Vec<_>>()
        );
        assert_eq!(result.other_revisions.len(), 2);
        assert_eq!(result.unpartitioned, 1);
    }
}

#[test]
fn coverage_charges_every_allocation_comparison_and_refusal_without_mutation() {
    let space = space(&["a", "b", "c"]);
    let bindings = vec![binding(&space, 0, 1), binding(&space, 2, 2)];
    let unchanged = bindings.clone();
    let mut charges = Vec::new();
    let result = assess(
        &space,
        &id("asset_key", 1),
        &scope(),
        bindings.iter(),
        &mut |n| {
            charges.push(n);
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(result.missing, [1]);
    for denied in 0..charges.len() {
        let mut at = 0;
        let result = assess(
            &space,
            &id("asset_key", 1),
            &scope(),
            bindings.iter(),
            &mut |_| {
                let here = at;
                at += 1;
                if here == denied {
                    Err(Error("RESOURCE_LIMIT"))
                } else {
                    Ok(())
                }
            },
        );
        assert!(matches!(result, Err(Error("RESOURCE_LIMIT"))));
        assert_eq!(bindings, unchanged);
    }
    let duplicated = [binding(&space, 0, 1), binding(&space, 0, 2)];
    assert!(matches!(
        assess(
            &space,
            &id("asset_key", 1),
            &scope(),
            duplicated.iter(),
            &mut |_| Ok(())
        ),
        Err(Error("DUPLICATE_COVERAGE_BINDING"))
    ));
    let empty = self::space(&[]);
    assert!(
        assess(
            &empty,
            &id("asset_key", 1),
            &scope(),
            bindings.iter(),
            &mut |_| Ok(())
        )
        .unwrap()
        .missing
        .is_empty()
    );
}

#[test]
fn accepted_coverage_request_has_whole_envelope_bounds_and_no_latest_default() {
    let input = json!({"expected_space_revision_id":id("partition_space",1),"asset_key_id":id("asset_key",1),
        "scope":scope(),"acceptance_event_id":format!("acceptance:r128:{:032x}",1)});
    let exact = Limits {
        bytes: flow_model::identity::canonical(&input, limits())
            .unwrap()
            .len(),
        nodes: 9,
        depth: 3,
        ..limits()
    };
    CoverageRequest::parse(&input, exact).unwrap();
    for small in [
        Limits {
            bytes: exact.bytes - 1,
            ..exact
        },
        Limits { nodes: 8, ..exact },
        Limits { depth: 2, ..exact },
    ] {
        assert!(CoverageRequest::parse(&input, small).is_err());
    }
    for field in [
        "expected_space_revision_id",
        "asset_key_id",
        "scope",
        "acceptance_event_id",
    ] {
        let mut candidate = input.clone();
        candidate.as_object_mut().unwrap().remove(field);
        assert!(CoverageRequest::parse(&candidate, limits()).is_err());
        let mut candidate = input.clone();
        candidate[field] = Value::Null;
        assert!(CoverageRequest::parse(&candidate, limits()).is_err());
    }
}
