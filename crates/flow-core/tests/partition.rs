use flow_core::partition::{compose, compose_with_meter, forward, forward_with_meter, inverse};
use flow_model::{
    Error, Limits,
    asset::{AssetPayload, PartitionSpace},
    partition::{MappingRelation, PartitionSubset, PinnedSpace, RelationBuilder, SubsetBuilder},
};
use serde_json::json;

fn limits() -> Limits {
    Limits {
        bytes: 16384,
        depth: 32,
        nodes: 4096,
        integer_digits: 64,
    }
}

fn space(names: &[&str]) -> PinnedSpace {
    let record = AssetPayload::Partitions(PartitionSpace {
        axis_definitions: Default::default(),
        axes: vec!["key".into()],
        members: names
            .iter()
            .map(|name| {
                [("key".into(), json!({"tag":"text","value":name}))]
                    .into_iter()
                    .collect()
            })
            .collect(),
    })
    .record(limits())
    .unwrap();
    PinnedSpace::from_record(&record, limits()).unwrap()
}

#[test]
fn sparse_membership_is_not_expanded_as_a_cartesian_product() {
    let record = AssetPayload::Partitions(PartitionSpace {
        axis_definitions: Default::default(),
        axes: vec!["region".into(), "tenant".into()],
        members: vec![
            [
                ("region".into(), json!({"tag":"text","value":"north"})),
                ("tenant".into(), json!({"tag":"text","value":"a"})),
            ]
            .into_iter()
            .collect(),
            [
                ("region".into(), json!({"tag":"text","value":"south"})),
                ("tenant".into(), json!({"tag":"text","value":"b"})),
            ]
            .into_iter()
            .collect(),
        ],
    })
    .record(limits())
    .unwrap();
    let source = PinnedSpace::from_record(&record, limits()).unwrap();
    let target = space(&["all"]);
    assert_eq!(source.len(), 2);
    let relation = MappingRelation::new(&source, &target, &[(0, 0), (1, 0)], limits()).unwrap();
    let selected = PartitionSubset::new(&source, &[1], limits()).unwrap();
    let mut work = 10000;
    assert_eq!(
        forward(&relation, &selected, &source, &target, limits(), &mut work)
            .unwrap()
            .member_indices(),
        &[0]
    );
    assert!(work < 10000);
    let selected = PartitionSubset::new(&target, &[0], limits()).unwrap();
    let mut work = 10000;
    assert_eq!(
        inverse(&relation, &selected, &source, &target, limits(), &mut work)
            .unwrap()
            .member_indices(),
        &[0, 1]
    );
}

#[test]
fn forward_and_inverse_match_an_independent_dense_oracle() {
    let source = space(&["a", "b", "c", "d", "e", "f", "g"]);
    let target = space(&["a", "b", "c", "d", "e"]);
    let mut random = 7u64;
    for _ in 0..64 {
        let mut next = || {
            random = random.wrapping_mul(6364136223846793005).wrapping_add(1);
            random >> 32
        };
        let mut pairs = Vec::new();
        for from in 0..source.len() {
            for to in 0..target.len() {
                if next().is_multiple_of(3) {
                    pairs.push((from, to));
                }
            }
        }
        let inputs = (0..source.len())
            .filter(|_| next().is_multiple_of(2))
            .collect::<Vec<_>>();
        let outputs = (0..target.len())
            .filter(|_| next().is_multiple_of(2))
            .collect::<Vec<_>>();
        let relation = MappingRelation::new(&source, &target, &pairs, limits()).unwrap();
        let expected = (0..target.len())
            .filter(|to| inputs.iter().any(|from| pairs.contains(&(*from, *to))))
            .collect::<Vec<_>>();
        let mut work = 10000;
        assert_eq!(
            forward(
                &relation,
                &PartitionSubset::new(&source, &inputs, limits()).unwrap(),
                &source,
                &target,
                limits(),
                &mut work
            )
            .unwrap()
            .member_indices(),
            expected
        );
        let expected = (0..source.len())
            .filter(|from| outputs.iter().any(|to| pairs.contains(&(*from, *to))))
            .collect::<Vec<_>>();
        let mut work = 10000;
        assert_eq!(
            inverse(
                &relation,
                &PartitionSubset::new(&target, &outputs, limits()).unwrap(),
                &source,
                &target,
                limits(),
                &mut work
            )
            .unwrap()
            .member_indices(),
            expected
        );
    }
}

#[test]
fn membership_changes_never_rebind_old_selections_or_relation_indices() {
    let old = space(&["a", "b"]);
    let new = space(&["a", "b", "c"]);
    let target = space(&["all"]);
    let relation = MappingRelation::new(&old, &target, &[(1, 0)], limits()).unwrap();
    let selected = PartitionSubset::new(&old, &[1], limits()).unwrap();
    let mut work = 10000;
    assert_eq!(
        forward(&relation, &selected, &new, &target, limits(), &mut work),
        Err(Error("PARTITION_SPACE_REVISION_MISMATCH"))
    );
    assert!(work < 10000);
    let changed = PartitionSubset::new(&new, &[1], limits()).unwrap();
    assert_eq!(
        forward(&relation, &changed, &old, &target, limits(), &mut work),
        Err(Error("PARTITION_SPACE_REVISION_MISMATCH"))
    );
}

#[test]
fn late_invalid_members_and_exhausted_work_return_no_partial_selection() {
    let source = space(&["a", "b"]);
    let target = space(&["all"]);
    for pairs in [vec![(0, 0), (1, 0), (0, 0)], vec![(0, 0), (2, 0)]] {
        let before = pairs.clone();
        assert!(MappingRelation::new(&source, &target, &pairs, limits()).is_err());
        assert_eq!(pairs, before);
    }
    assert_eq!(
        PartitionSubset::new(&source, &[0, 0], limits()),
        Err(Error("DUPLICATE_PARTITION_MEMBER"))
    );
    let selected = PartitionSubset::new(&source, &[0, 1], limits()).unwrap();
    let before = selected.clone();
    let relation = MappingRelation::new(&source, &target, &[(0, 0), (1, 0)], limits()).unwrap();
    let mut work = 1;
    assert_eq!(
        forward(&relation, &selected, &source, &target, limits(), &mut work),
        Err(Error("RESOURCE_LIMIT"))
    );
    assert_eq!(selected, before);
    assert_eq!(work, 0);
}

#[test]
fn borrowed_representation_preflight_matches_canonical_byte_node_and_depth_limits() {
    let source = space(&["a", "b"]);
    let target = space(&["all"]);
    let subset = PartitionSubset::new(&source, &[1, 0], limits()).unwrap();
    assert_eq!(
        subset,
        PartitionSubset::new(&source, &[0, 1], limits()).unwrap()
    );
    let canonical =
        flow_model::identity::canonical(&serde_json::to_value(&subset).unwrap(), limits()).unwrap();
    let exact = Limits {
        bytes: canonical.len(),
        nodes: 5,
        depth: 2,
        ..limits()
    };
    assert_eq!(
        PartitionSubset::new(&source, &[1, 0], exact).unwrap(),
        subset
    );
    for invalid in [
        Limits {
            bytes: exact.bytes - 1,
            ..exact
        },
        Limits { nodes: 4, ..exact },
        Limits { depth: 1, ..exact },
    ] {
        assert_eq!(
            PartitionSubset::new(&source, &[0, 1], invalid),
            Err(Error("RESOURCE_LIMIT"))
        );
    }
    assert_eq!(
        PartitionSubset::new(
            &source,
            &[],
            Limits {
                bytes: 0,
                ..limits()
            }
        ),
        Err(Error("INVALID_LIMITS"))
    );
    let relation = MappingRelation::new(&source, &target, &[(1, 0), (0, 0)], limits()).unwrap();
    let canonical =
        flow_model::identity::canonical(&serde_json::to_value(&relation).unwrap(), limits())
            .unwrap();
    let exact = Limits {
        bytes: canonical.len(),
        nodes: 10,
        depth: 3,
        ..limits()
    };
    assert_eq!(
        MappingRelation::new(&source, &target, &[(0, 0), (1, 0)], exact).unwrap(),
        relation
    );
    for invalid in [
        Limits {
            bytes: exact.bytes - 1,
            ..exact
        },
        Limits { nodes: 9, ..exact },
        Limits { depth: 2, ..exact },
    ] {
        assert_eq!(
            MappingRelation::new(&source, &target, &[(0, 0), (1, 0)], invalid),
            Err(Error("RESOURCE_LIMIT"))
        );
    }
}

#[test]
fn incremental_result_admission_refuses_growth_without_mutating_the_valid_prefix() {
    let source = space(&["a", "b"]);
    let both = PartitionSubset::new(&source, &[0, 1], limits()).unwrap();
    let size = flow_model::identity::canonical(&serde_json::to_value(both).unwrap(), limits())
        .unwrap()
        .len();
    let mut builder = SubsetBuilder::new(
        &source,
        Limits {
            bytes: size - 1,
            ..limits()
        },
    )
    .unwrap();
    builder.insert_at(0, 0).unwrap();
    let before_bytes = builder.encoded_bytes();
    assert_eq!(builder.insert_at(1, 1), Err(Error("RESOURCE_LIMIT")));
    assert_eq!(builder.members(), &[0]);
    assert_eq!(builder.encoded_bytes(), before_bytes);
    assert_eq!(
        builder.insert_at(0, 0),
        Err(Error("NONCANONICAL_PARTITION_MEMBERS"))
    );
    assert_eq!(
        builder.insert_at(1, 2),
        Err(Error("PARTITION_NOT_IN_SPACE"))
    );
    assert_eq!(
        builder.finish(),
        PartitionSubset::new(&source, &[0], limits()).unwrap()
    );
}

#[test]
fn operation_meter_includes_empty_work_lookup_copy_and_final_representation_admission() {
    let source = space(&["a", "b", "c"]);
    let target = space(&["a", "b", "c"]);
    let relation =
        MappingRelation::new(&source, &target, &[(0, 2), (1, 1), (2, 0)], limits()).unwrap();
    let selected = PartitionSubset::new(&source, &[0, 1, 2], limits()).unwrap();
    let mut charges = Vec::new();
    let expected = forward_with_meter(
        &relation,
        &selected,
        &source,
        &target,
        limits(),
        &mut |cost| {
            charges.push(cost);
            Ok(())
        },
    )
    .unwrap();
    let total: usize = charges.iter().sum();
    assert!(total > relation.pairs().len());
    let mut work = total;
    assert_eq!(
        forward(&relation, &selected, &source, &target, limits(), &mut work).unwrap(),
        expected
    );
    assert_eq!(work, 0);
    let mut work = total - 1;
    assert_eq!(
        forward(&relation, &selected, &source, &target, limits(), &mut work),
        Err(Error("RESOURCE_LIMIT"))
    );
    // Deny the actual final-preparation callback after all traversed edges.
    let mut calls = 0;
    assert_eq!(
        forward_with_meter(
            &relation,
            &selected,
            &source,
            &target,
            limits(),
            &mut |_| {
                calls += 1;
                if calls == charges.len() {
                    Err(Error("RESOURCE_LIMIT"))
                } else {
                    Ok(())
                }
            }
        ),
        Err(Error("RESOURCE_LIMIT"))
    );
    assert_eq!(calls, charges.len());
    let empty = MappingRelation::new(&source, &target, &[], limits()).unwrap();
    let mut work = 0;
    assert_eq!(
        forward(&empty, &selected, &source, &target, limits(), &mut work),
        Err(Error("RESOURCE_LIMIT"))
    );
    let mut work = 10000;
    assert!(
        forward(&empty, &selected, &source, &target, limits(), &mut work)
            .unwrap()
            .member_indices()
            .is_empty()
    );
    assert!(work < 10000);
}

#[test]
fn record_tampering_target_revisions_and_inverse_mismatches_refuse() {
    let source = space(&["a", "b"]);
    let target = space(&["all"]);
    let replacement = space(&["changed"]);
    let relation = MappingRelation::new(&source, &target, &[(0, 0)], limits()).unwrap();
    let selected = PartitionSubset::new(&source, &[0], limits()).unwrap();
    let mut work = 10000;
    assert_eq!(
        forward(
            &relation,
            &selected,
            &source,
            &replacement,
            limits(),
            &mut work
        ),
        Err(Error("PARTITION_SPACE_REVISION_MISMATCH"))
    );
    let wrong = PartitionSubset::new(&replacement, &[0], limits()).unwrap();
    assert_eq!(
        inverse(&relation, &wrong, &source, &target, limits(), &mut work),
        Err(Error("PARTITION_SPACE_REVISION_MISMATCH"))
    );
    let mut tampered = AssetPayload::Partitions(source.space().clone())
        .record(limits())
        .unwrap();
    tampered["payload"]["members"][0]["key"]["value"] = json!("aa");
    assert!(matches!(
        PinnedSpace::from_record(&tampered, limits()),
        Err(Error("IDENTITY_MISMATCH"))
    ));
    let wrong = AssetPayload::Key(
        flow_model::asset::AssetKey::new("demo", &["key".into()], limits()).unwrap(),
    )
    .record(limits())
    .unwrap();
    assert!(matches!(
        PinnedSpace::from_record(&wrong, limits()),
        Err(Error("PARTITION_SPACE_REQUIRED"))
    ));
    assert_eq!(
        PartitionSubset::new(&source, &[0, 2], limits()),
        Err(Error("PARTITION_NOT_IN_SPACE"))
    );
    assert_eq!(
        MappingRelation::new(&source, &target, &[(0, 0), (1, 1)], limits()),
        Err(Error("PARTITION_NOT_IN_SPACE"))
    );
}

#[test]
fn sparse_composition_matches_a_three_loop_oracle_and_inverse_impact() {
    let source = space(&["a", "b", "c", "d", "e", "f", "g"]);
    let middle = space(&["a", "b", "c", "d", "e"]);
    let target = space(&["a", "b", "c", "d"]);
    let mut seed = 19u64;
    for _ in 0..64 {
        let mut next = || {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            seed >> 32
        };
        let mut first = Vec::new();
        let mut second = Vec::new();
        for a in 0..source.len() {
            for b in 0..middle.len() {
                if next().is_multiple_of(3) {
                    first.push((a, b));
                }
            }
        }
        for b in 0..middle.len() {
            for c in 0..target.len() {
                if next().is_multiple_of(3) {
                    second.push((b, c));
                }
            }
        }
        let left = MappingRelation::new(&source, &middle, &first, limits()).unwrap();
        let right = MappingRelation::new(&middle, &target, &second, limits()).unwrap();
        let mut expected = Vec::new();
        for a in 0..source.len() {
            for c in 0..target.len() {
                let mut reachable = false;
                for b in 0..middle.len() {
                    if first.contains(&(a, b)) && second.contains(&(b, c)) {
                        reachable = true;
                    }
                }
                if reachable {
                    expected.push((a, c));
                }
            }
        }
        let mut work = 100000;
        let joined = compose(
            &left,
            &right,
            &source,
            &middle,
            &target,
            limits(),
            &mut work,
        )
        .unwrap();
        assert_eq!(joined.pairs(), expected);
        let changed = PartitionSubset::new(&target, &[0, 2], limits()).unwrap();
        let mut work = 100000;
        let composed_impact =
            inverse(&joined, &changed, &source, &target, limits(), &mut work).unwrap();
        let mut work = 100000;
        let mid_impact = inverse(&right, &changed, &middle, &target, limits(), &mut work).unwrap();
        assert_eq!(
            inverse(&left, &mid_impact, &source, &middle, limits(), &mut work).unwrap(),
            composed_impact
        );
    }
}

#[test]
fn composition_deduplicates_paths_checks_middle_revision_and_refuses_partial_output() {
    let source = space(&["a", "b"]);
    let middle = space(&["a", "b"]);
    let target = space(&["all"]);
    let first =
        MappingRelation::new(&source, &middle, &[(0, 0), (0, 1), (1, 1)], limits()).unwrap();
    let second = MappingRelation::new(&middle, &target, &[(0, 0), (1, 0)], limits()).unwrap();
    let mut charges = Vec::new();
    let joined = compose_with_meter(
        &first,
        &second,
        &source,
        &middle,
        &target,
        limits(),
        &mut |n| {
            charges.push(n);
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(joined.pairs(), &[(0, 0), (1, 0)]);
    let mut work = charges.iter().sum();
    assert_eq!(
        compose(
            &first,
            &second,
            &source,
            &middle,
            &target,
            limits(),
            &mut work
        )
        .unwrap(),
        joined
    );
    assert_eq!(work, 0);
    let mut work = charges.iter().sum::<usize>() - 1;
    assert_eq!(
        compose(
            &first,
            &second,
            &source,
            &middle,
            &target,
            limits(),
            &mut work
        ),
        Err(Error("RESOURCE_LIMIT"))
    );
    let bytes = flow_model::identity::canonical(&serde_json::to_value(&joined).unwrap(), limits())
        .unwrap()
        .len();
    let mut work = 100000;
    assert_eq!(
        compose(
            &first,
            &second,
            &source,
            &middle,
            &target,
            Limits {
                bytes: bytes - 1,
                ..limits()
            },
            &mut work
        ),
        Err(Error("RESOURCE_LIMIT"))
    );
    let replacement = space(&["a", "b", "c"]);
    assert_eq!(
        compose(
            &first,
            &second,
            &source,
            &replacement,
            &target,
            limits(),
            &mut work
        ),
        Err(Error("PARTITION_SPACE_REVISION_MISMATCH"))
    );
    let mut builder = RelationBuilder::new(
        &source,
        &target,
        Limits {
            bytes: bytes - 1,
            ..limits()
        },
    )
    .unwrap();
    builder.insert_at(0, (0, 0)).unwrap();
    let before = builder.encoded_bytes();
    assert_eq!(builder.insert_at(1, (1, 0)), Err(Error("RESOURCE_LIMIT")));
    assert_eq!(builder.pairs(), &[(0, 0)]);
    assert_eq!(builder.encoded_bytes(), before);
}

#[test]
fn composition_empty_disjoint_representation_and_every_endpoint_are_checked() {
    let source = space(&["s0", "s1"]);
    let middle = space(&["m0", "m1"]);
    let target = space(&["t0", "t1"]);
    for (left, right) in [
        (&[][..], &[][..]),
        (&[(0, 0)][..], &[][..]),
        (&[][..], &[(0, 0)][..]),
        (&[(0, 0)][..], &[(1, 1)][..]),
    ] {
        let first = MappingRelation::new(&source, &middle, left, limits()).unwrap();
        let second = MappingRelation::new(&middle, &target, right, limits()).unwrap();
        let mut work = 100000;
        let empty = compose(
            &first,
            &second,
            &source,
            &middle,
            &target,
            limits(),
            &mut work,
        )
        .unwrap();
        assert!(empty.pairs().is_empty());
        let bytes =
            flow_model::identity::canonical(&serde_json::to_value(empty).unwrap(), limits())
                .unwrap()
                .len();
        let exact = Limits {
            bytes,
            nodes: 4,
            depth: 1,
            ..limits()
        };
        assert!(compose(&first, &second, &source, &middle, &target, exact, &mut work).is_ok());
        for short in [
            Limits {
                bytes: bytes - 1,
                ..exact
            },
            Limits { nodes: 3, ..exact },
        ] {
            assert_eq!(
                compose(&first, &second, &source, &middle, &target, short, &mut work),
                Err(Error("RESOURCE_LIMIT"))
            );
        }
    }
    let first = MappingRelation::new(&source, &middle, &[(0, 0), (1, 1)], limits()).unwrap();
    let second = MappingRelation::new(&middle, &target, &[(0, 0), (1, 1)], limits()).unwrap();
    let replacement = space(&["new0", "new1"]);
    for (s, m, t) in [
        (&replacement, &middle, &target),
        (&source, &replacement, &target),
        (&source, &middle, &replacement),
    ] {
        assert_eq!(
            compose(&first, &second, s, m, t, limits(), &mut 100000),
            Err(Error("PARTITION_SPACE_REVISION_MISMATCH"))
        );
    }
    let changed_left = MappingRelation::new(&source, &replacement, &[(0, 0)], limits()).unwrap();
    let changed_right = MappingRelation::new(&replacement, &target, &[(0, 0)], limits()).unwrap();
    for (left, right) in [(&changed_left, &second), (&first, &changed_right)] {
        assert_eq!(
            compose(
                left,
                right,
                &source,
                &middle,
                &target,
                limits(),
                &mut 100000
            ),
            Err(Error("PARTITION_SPACE_REVISION_MISMATCH"))
        );
    }
    let exact = Limits {
        nodes: 10,
        depth: 3,
        ..limits()
    };
    assert!(
        compose(
            &first,
            &second,
            &source,
            &middle,
            &target,
            exact,
            &mut 100000
        )
        .is_ok()
    );
    for short in [Limits { nodes: 9, ..exact }, Limits { depth: 2, ..exact }] {
        assert_eq!(
            compose(
                &first,
                &second,
                &source,
                &middle,
                &target,
                short,
                &mut 100000
            ),
            Err(Error("RESOURCE_LIMIT"))
        );
    }
}

#[test]
fn composition_bills_descending_insert_shifts_duplicate_paths_and_final_preparation() {
    let source = space(&["start"]);
    let middle_names = (0..65).map(|n| format!("m{n:02}")).collect::<Vec<_>>();
    let target_names = (0..64).map(|n| format!("t{n:02}")).collect::<Vec<_>>();
    let middle = space(&middle_names.iter().map(String::as_str).collect::<Vec<_>>());
    let target = space(&target_names.iter().map(String::as_str).collect::<Vec<_>>());
    let first = MappingRelation::new(
        &source,
        &middle,
        &(0..65).map(|n| (0, n)).collect::<Vec<_>>(),
        limits(),
    )
    .unwrap();
    let mut pairs = (0..64).map(|n| (n, 63 - n)).collect::<Vec<_>>();
    pairs.extend((0..64).map(|n| (64, n)));
    let second = MappingRelation::new(&middle, &target, &pairs, limits()).unwrap();
    let mut charges = Vec::new();
    let joined = compose_with_meter(
        &first,
        &second,
        &source,
        &middle,
        &target,
        limits(),
        &mut |n| {
            charges.push(n);
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(joined.pairs(), &(0..64).map(|n| (0, n)).collect::<Vec<_>>());
    // Inserting descending targets shifts 0+1+...+63 pairs, each two indices,
    // independently of allocator growth, lookups, duplicate paths and encoding.
    // Exclude fixed preparation/final callbacks; path visits and comparisons
    // cost at most two per callback. Isolate unique insertions so unrelated
    // lookup/deduplication work cannot hide missing shifts. No capacity assumed.
    let insertions = charges[3..charges.len() - 1]
        .iter()
        .copied()
        .filter(|cost| *cost > 2)
        .collect::<Vec<_>>();
    assert_eq!(insertions.len(), 64);
    for (prior, cost) in insertions.into_iter().enumerate() {
        let target = 63 - prior;
        let digits = if target < 10 { 1 } else { 2 };
        assert!(cost >= 2 * (prior + 1) + 1 + digits + 8);
    }
    let mut calls = 0;
    assert_eq!(
        compose_with_meter(
            &first,
            &second,
            &source,
            &middle,
            &target,
            limits(),
            &mut |_| {
                calls += 1;
                if calls == charges.len() {
                    Err(Error("RESOURCE_LIMIT"))
                } else {
                    Ok(())
                }
            }
        ),
        Err(Error("RESOURCE_LIMIT"))
    );
    assert_eq!(calls, charges.len());
}
