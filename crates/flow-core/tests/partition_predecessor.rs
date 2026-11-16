use flow_core::partition::predecessor::{PredecessorRange, derive};
use flow_model::{
    Error, Limits,
    asset::{AssetPayload, PartitionSpace},
    calendar::PinnedCalendar,
    partition::{PinnedSpace, window::LocalGrain},
};
use serde_json::{Value, json};

fn limits() -> Limits {
    Limits {
        bytes: 65536,
        nodes: 4096,
        depth: 32,
        integer_digits: 64,
    }
}

fn space(values: &[(i64, &str)]) -> PinnedSpace {
    let mut members: Vec<_> = values
        .iter()
        .map(|(utc, tenant)| {
            [
                ("day".into(), json!({"tag":"int","decimal":utc.to_string()})),
                ("tenant".into(), json!({"tag":"text","value":tenant})),
            ]
            .into_iter()
            .collect()
        })
        .collect();
    members.sort_by_key(|member| serde_json::to_vec(member).unwrap());
    let record = AssetPayload::Partitions(PartitionSpace {
        axis_definitions: Default::default(),
        axes: vec!["day".into(), "tenant".into()],
        members,
    })
    .record(limits())
    .unwrap();
    PinnedSpace::from_record(&record, limits()).unwrap()
}

fn utc_calendar() -> PinnedCalendar {
    let mut raw = b"TZif\0".to_vec();
    raw.extend_from_slice(&[0; 15]);
    for count in [0u32, 0, 0, 0, 1, 2] {
        raw.extend_from_slice(&count.to_be_bytes());
    }
    raw.extend_from_slice(&0i32.to_be_bytes());
    raw.extend_from_slice(&[0, 0]);
    raw.extend_from_slice(b"X\0");
    PinnedCalendar::from_tzif(&raw, -1000000, 2000000, limits(), &mut |_| Ok(())).unwrap()
}

fn coordinate(space: &PinnedSpace, index: usize) -> (i64, String) {
    let member = &space.space().members[index];
    (
        member["day"]["decimal"].as_str().unwrap().parse().unwrap(),
        member["tenant"]["value"].as_str().unwrap().into(),
    )
}

#[test]
fn exhaustive_sparse_tenant_oracle_preserves_explicit_boundaries_and_never_skips() {
    let calendar = utc_calendar();
    for mask in 0..256 {
        let values: Vec<_> = (0..8)
            .filter(|bit| mask & (1 << bit) != 0)
            .map(|bit| ((10 + bit / 2) * 86400, if bit % 2 == 0 { "a" } else { "b" }))
            .collect();
        let space = space(&values);
        let by_coordinate: std::collections::BTreeMap<_, _> = (0..space.len())
            .map(|index| (coordinate(&space, index), index))
            .collect();
        for lag in [1, 2] {
            let mut expected_edges = Vec::new();
            let mut expected_seeds = Vec::new();
            let mut missing = false;
            for ((day, tenant), target) in &by_coordinate {
                let prior = day - lag * 86400;
                if prior < 10 * 86400 {
                    expected_seeds.push(*target);
                } else if let Some(source) = by_coordinate.get(&(prior, tenant.clone())) {
                    expected_edges.push((*source, *target));
                } else {
                    missing = true;
                }
            }
            let result = derive(
                &space,
                "day",
                &calendar,
                PredecessorRange::new(LocalGrain::Day, 10 * 86400, 14 * 86400, lag).unwrap(),
                limits(),
                &mut |_| Ok(()),
            );
            if missing {
                assert!(
                    matches!(result, Err(Error("MISSING_PREDECESSOR_STATE"))),
                    "mask={mask} lag={lag}"
                );
            } else {
                let result = result.unwrap();
                expected_edges.sort_unstable();
                expected_seeds.sort_unstable();
                assert_eq!(result.relation.pairs(), expected_edges);
                assert_eq!(result.seeds.member_indices(), expected_seeds);
                for &(from, to) in result.relation.pairs() {
                    assert!(coordinate(&space, from).0 < coordinate(&space, to).0);
                    assert_eq!(coordinate(&space, from).1, coordinate(&space, to).1);
                }
            }
        }
    }
}

fn future_fixture() -> (Value, PinnedCalendar) {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/partitions/posix-calendar-libc-v2.json"
    ))
    .unwrap();
    let case = fixture["cases"][2].clone();
    let (pairs, remainder) = case["tzif_hex"]
        .as_str()
        .unwrap()
        .as_bytes()
        .as_chunks::<2>();
    assert!(remainder.is_empty());
    let raw: Vec<_> = pairs
        .iter()
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
        .collect();
    let calendar = PinnedCalendar::from_tzif_with_future_rules(
        &raw,
        case["start_utc"].as_i64().unwrap(),
        case["end_utc"].as_i64().unwrap(),
        limits(),
        &mut |_| Ok(()),
    )
    .unwrap();
    (case, calendar)
}

// Independent fixture interval lookup, not native point/window resolution.
fn oracle_utc(case: &Value, local: i64) -> Vec<i64> {
    case["intervals"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|interval| {
            let utc = local - interval["offset_seconds"].as_i64().unwrap();
            (interval["start_utc"].as_i64().unwrap() <= utc
                && utc < interval["end_utc"].as_i64().unwrap())
            .then_some(utc)
        })
        .collect()
}

#[test]
fn future_civil_days_have_23_and_25_hour_predecessor_edges() {
    let (case, calendar) = future_fixture();
    for (interval, offset, elapsed) in [(2, 18000, 23), (3, 14400, 25)] {
        let transition = case["intervals"][interval]["end_utc"].as_i64().unwrap();
        let first_local = (transition - offset).div_euclid(86400) * 86400;
        let first = oracle_utc(&case, first_local);
        let second = oracle_utc(&case, first_local + 86400);
        assert_eq!(first.len(), 1);
        assert_eq!(second.len(), 1);
        assert_eq!(second[0] - first[0], elapsed * 3600);
        let space = space(&[(first[0], "a"), (second[0], "a")]);
        let result = derive(
            &space,
            "day",
            &calendar,
            PredecessorRange::new(LocalGrain::Day, first_local, first_local + 2 * 86400, 1)
                .unwrap(),
            limits(),
            &mut |_| Ok(()),
        )
        .unwrap();
        assert_eq!(result.relation.pairs().len(), 1);
        let (from, to) = result.relation.pairs()[0];
        assert_eq!(
            coordinate(&space, to).0 - coordinate(&space, from).0,
            elapsed * 3600
        );
        assert_eq!(result.seeds.member_indices(), &[from]);
    }
}

#[test]
fn fold_ambiguity_gap_missing_and_unaligned_state_refuse_without_guessing() {
    let (case, calendar) = future_fixture();
    let fall = case["intervals"][3]["end_utc"].as_i64().unwrap() - 18000;
    let folds = oracle_utc(&case, fall);
    assert_eq!(folds.len(), 2);
    let one_branch = space(&[(folds[0], "a")]);
    assert!(matches!(
        derive(
            &one_branch,
            "day",
            &calendar,
            PredecessorRange::new(LocalGrain::Hour, fall, fall + 3600, 1).unwrap(),
            limits(),
            &mut |_| Ok(())
        ),
        Err(Error("AMBIGUOUS_PREDECESSOR_STATE"))
    ));
    let fold_space = space(&[(folds[0], "a"), (folds[1], "a")]);
    assert!(matches!(
        derive(
            &fold_space,
            "day",
            &calendar,
            PredecessorRange::new(LocalGrain::Hour, fall, fall + 3600, 1).unwrap(),
            limits(),
            &mut |_| Ok(())
        ),
        Err(Error("AMBIGUOUS_PREDECESSOR_STATE"))
    ));
    let gap = case["intervals"][2]["end_utc"].as_i64().unwrap() - 18000;
    assert!(oracle_utc(&case, gap).is_empty());
    let gap_space = space(&[
        (oracle_utc(&case, gap - 3600)[0], "a"),
        (oracle_utc(&case, gap + 3600)[0], "a"),
    ]);
    assert!(matches!(
        derive(
            &gap_space,
            "day",
            &calendar,
            PredecessorRange::new(LocalGrain::Hour, gap - 3600, gap + 7200, 1).unwrap(),
            limits(),
            &mut |_| Ok(())
        ),
        Err(Error("MISSING_PREDECESSOR_STATE"))
    ));
    let static_calendar = utc_calendar();
    assert!(matches!(
        derive(
            &space(&[(1, "a")]),
            "day",
            &static_calendar,
            PredecessorRange::new(LocalGrain::Hour, 0, 3600, 1).unwrap(),
            limits(),
            &mut |_| Ok(())
        ),
        Err(Error("PREDECESSOR_MEMBER_NOT_GRAIN_START"))
    ));
}

#[test]
fn complete_derivation_obeys_exact_short_zero_fresh_and_every_callback_failure() {
    let space = space(&[
        (864000, "a"),
        (950400, "a"),
        (1036800, "a"),
        (864000, "b"),
        (950400, "b"),
        (1036800, "b"),
    ]);
    let calendar = utc_calendar();
    let range = PredecessorRange::new(LocalGrain::Day, 864000, 1123200, 1).unwrap();
    let mut work = 0;
    let mut callbacks = 0;
    let expected = derive(&space, "day", &calendar, range, limits(), &mut |n| {
        work += n;
        callbacks += 1;
        Ok(())
    })
    .unwrap();
    println!("portable_predecessor_complete_work={work} callbacks={callbacks}");
    for allowance in [0, work - 1, work] {
        let mut remaining = allowance;
        let result = derive(&space, "day", &calendar, range, limits(), &mut |n| {
            remaining = remaining.checked_sub(n).ok_or(Error("RESOURCE_LIMIT"))?;
            Ok(())
        });
        if allowance < work {
            assert!(matches!(result, Err(Error("RESOURCE_LIMIT"))));
        } else {
            assert_eq!(result.unwrap().relation.pairs(), expected.relation.pairs());
            assert_eq!(remaining, 0);
        }
    }
    for failed in 0..callbacks {
        let mut call = 0;
        assert!(matches!(
            derive(&space, "day", &calendar, range, limits(), &mut |_| {
                let fail = call == failed;
                call += 1;
                if fail { Err(Error("CANCELED")) } else { Ok(()) }
            }),
            Err(Error("CANCELED"))
        ));
    }
    assert_eq!(
        derive(&space, "day", &calendar, range, limits(), &mut |_| Ok(()))
            .unwrap()
            .relation
            .pairs(),
        expected.relation.pairs()
    );
    for small in [
        Limits {
            bytes: 10,
            ..limits()
        },
        Limits {
            nodes: 1,
            ..limits()
        },
        Limits {
            integer_digits: 3,
            ..limits()
        },
    ] {
        assert!(matches!(
            derive(&space, "day", &calendar, range, small, &mut |_| Ok(())),
            Err(Error("RESOURCE_LIMIT"))
        ));
    }
}

#[test]
fn invalid_ranges_axes_and_unproven_horizons_refuse() {
    for (start, end, lag) in [
        (0, 0, 1),
        (0, 86400, 0),
        (0, 86400, -1),
        (1, 86400, 1),
        (0, 86401, 1),
    ] {
        assert!(matches!(
            PredecessorRange::new(LocalGrain::Day, start, end, lag),
            Err(Error("INVALID_PREDECESSOR_RANGE"))
        ));
    }
    let calendar = utc_calendar();
    let space = space(&[]);
    let range = PredecessorRange::new(LocalGrain::Day, 0, 86400, 1).unwrap();
    assert!(matches!(
        derive(
            &space,
            "absent",
            &calendar,
            range,
            limits(),
            &mut |_| Ok(())
        ),
        Err(Error("TIME_AXIS_NOT_IN_SPACE"))
    ));
    let outside = PredecessorRange::new(LocalGrain::Day, -1036800, 86400, 1).unwrap();
    assert!(matches!(
        derive(&space, "day", &calendar, outside, limits(), &mut |_| Ok(())),
        Err(Error("CALENDAR_HORIZON_UNPROVEN"))
    ));
}

#[test]
fn finite_lower_boundary_ignores_earlier_state_and_large_lag_never_overflows() {
    let calendar = utc_calendar();
    let space = space(&[(9 * 86400, "a"), (10 * 86400, "a"), (11 * 86400, "a")]);
    let range = PredecessorRange::new(LocalGrain::Day, 10 * 86400, 12 * 86400, 1).unwrap();
    let plan = derive(&space, "day", &calendar, range, limits(), &mut |_| Ok(())).unwrap();
    assert_eq!(plan.relation.pairs().len(), 1);
    assert_eq!(plan.seeds.member_indices().len(), 1);
    assert_eq!(
        coordinate(&space, plan.seeds.member_indices()[0]),
        (10 * 86400, "a".into())
    );
    let large = PredecessorRange::new(LocalGrain::Day, 10 * 86400, 12 * 86400, i64::MAX).unwrap();
    let plan = derive(&space, "day", &calendar, large, limits(), &mut |_| Ok(())).unwrap();
    assert!(plan.relation.pairs().is_empty());
    assert_eq!(plan.seeds.member_indices().len(), 2);
    let negative = crate::space(&[(-2 * 86400, "a"), (-86400, "a"), (0, "a")]);
    let range = PredecessorRange::new(LocalGrain::Day, -2 * 86400, 86400, 1).unwrap();
    let plan = derive(
        &negative,
        "day",
        &calendar,
        range,
        limits(),
        &mut |_| Ok(()),
    )
    .unwrap();
    assert_eq!(plan.relation.pairs().len(), 2);
    for &(from, to) in plan.relation.pairs() {
        assert!(coordinate(&negative, from).0 < coordinate(&negative, to).0);
    }
}

#[test]
fn every_non_time_axis_is_preserved_including_boolean_and_null_coordinates() {
    let calendar = utc_calendar();
    for omit in [false, true] {
        let mut members: Vec<_> = [(0, false), (0, true), (3600, false), (3600, true)]
            .into_iter()
            .filter(|&(utc, flag)| !(omit && utc == 0 && flag))
            .map(|(utc, flag)| {
                [
                    ("day".into(), json!({"tag":"int","decimal":utc.to_string()})),
                    ("flag".into(), json!({"tag":"bool","value":flag})),
                    ("optional".into(), json!({"tag":"null"})),
                    ("tenant".into(), json!({"tag":"text","value":"a"})),
                ]
                .into_iter()
                .collect()
            })
            .collect();
        members.sort_by_key(|member| serde_json::to_vec(member).unwrap());
        let record = AssetPayload::Partitions(PartitionSpace {
            axes: vec![
                "day".into(),
                "flag".into(),
                "optional".into(),
                "tenant".into(),
            ],
            axis_definitions: Default::default(),
            members,
        })
        .record(limits())
        .unwrap();
        let space = PinnedSpace::from_record(&record, limits()).unwrap();
        let result = derive(
            &space,
            "day",
            &calendar,
            PredecessorRange::new(LocalGrain::Hour, 0, 7200, 1).unwrap(),
            limits(),
            &mut |_| Ok(()),
        );
        if omit {
            assert!(matches!(result, Err(Error("MISSING_PREDECESSOR_STATE"))));
        } else {
            let result = result.unwrap();
            assert_eq!(result.relation.pairs().len(), 2);
            assert_eq!(result.seeds.member_indices().len(), 2);
            for &(from, to) in result.relation.pairs() {
                assert_eq!(
                    space.space().members[from]["flag"],
                    space.space().members[to]["flag"]
                );
            }
        }
    }
}
