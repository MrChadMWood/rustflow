use flow_core::partition::window::select as select_intervals;
use flow_model::{
    Error, Limits,
    asset::{AssetPayload, PartitionSpace},
    partition::{
        PinnedSpace,
        time::TimeAxisBinding,
        window::{LocalGrain, LocalWindow},
    },
};
use serde_json::json;

fn limits() -> Limits {
    Limits {
        bytes: 16384,
        nodes: 4096,
        depth: 32,
        integer_digits: 64,
    }
}

struct Selected {
    utc_intervals: Vec<flow_model::calendar::OffsetInterval>,
    subset: flow_model::partition::PartitionSubset,
}

fn select(
    fields: &flow_model::partition::time::TimeAxisFields<'_>,
    space: &PinnedSpace,
    window: LocalWindow,
    limits: Limits,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<Selected, Error> {
    let calendar = fields.compile(space, limits, charge)?;
    let utc_intervals = calendar.resolve_local_window(window, limits, charge)?;
    let subset = select_intervals(space, fields.axis(), &utc_intervals, limits, charge)?;
    Ok(Selected {
        utc_intervals,
        subset,
    })
}

fn fixture(values: &[(i64, &str)]) -> (PinnedSpace, TimeAxisBinding) {
    let mut members: Vec<_> = values
        .iter()
        .map(|(utc, tenant)| {
            [
                (
                    "hour".into(),
                    json!({"tag":"int","decimal":utc.to_string()}),
                ),
                ("tenant".into(), json!({"tag":"text","value":tenant})),
            ]
            .into_iter()
            .collect()
        })
        .collect();
    members.sort_by_key(|member| serde_json::to_vec(member).unwrap());
    let record = AssetPayload::Partitions(PartitionSpace {
        axis_definitions: Default::default(),
        axes: vec!["hour".into(), "tenant".into()],
        members,
    })
    .record(limits())
    .unwrap();
    let space = PinnedSpace::from_record(&record, limits()).unwrap();
    let mut raw = b"TZif\0".to_vec();
    raw.extend_from_slice(&[0; 15]);
    for count in [0u32, 0, 0, 4, 2, 4] {
        raw.extend_from_slice(&count.to_be_bytes());
    }
    for time in [-20000i32, 0, 3600, 20000] {
        raw.extend_from_slice(&time.to_be_bytes());
    }
    raw.extend_from_slice(&[0, 1, 0, 0]);
    for (offset, name) in [(0i32, 0u8), (3600, 2)] {
        raw.extend_from_slice(&offset.to_be_bytes());
        raw.extend_from_slice(&[0, name]);
    }
    raw.extend_from_slice(b"X\0Y\0");
    let binding = TimeAxisBinding {
        space_revision_id: space.id().into(),
        axis: "hour".into(),
        tzif_hex: raw.iter().map(|byte| format!("{byte:02x}")).collect(),
        start_utc: "-20000".into(),
        end_utc: "20000".into(),
    };
    (space, binding)
}

#[test]
fn sparse_window_keeps_tenant_duplicates_both_fold_instants_and_empty_causes() {
    let (space, binding) = fixture(&[(400, "a"), (400, "b"), (4000, "a"), (7200, "c")]);
    let fields = binding.fields(limits(), &mut |_| Ok(())).unwrap();
    let fold = LocalWindow::containing(LocalGrain::Hour, 4000, 0).unwrap();
    let result = select(&fields, &space, fold, limits(), &mut |_| Ok(())).unwrap();
    let expected: Vec<_> = space
        .space()
        .members
        .iter()
        .enumerate()
        .filter_map(|(index, member)| {
            let utc: i64 = member["hour"]["decimal"].as_str().unwrap().parse().unwrap();
            let local = if (0..3600).contains(&utc) {
                utc + 3600
            } else {
                utc
            };
            (3600..7200).contains(&local).then_some(index)
        })
        .collect();
    assert_eq!(result.subset.member_indices(), expected);
    assert_eq!(expected.len(), 3);
    assert_eq!(space.len(), 4);
    assert_eq!(result.subset.space_revision_id(), space.id());
    assert_eq!(result.utc_intervals.len(), 2);
    let gap = select(
        &fields,
        &space,
        LocalWindow::containing(LocalGrain::Hour, 0, 0).unwrap(),
        limits(),
        &mut |_| Ok(()),
    )
    .unwrap();
    assert!(gap.utc_intervals.is_empty());
    assert!(gap.subset.member_indices().is_empty());
    let absent = select(
        &fields,
        &space,
        LocalWindow::containing(LocalGrain::Hour, -1, 0).unwrap(),
        limits(),
        &mut |_| Ok(()),
    )
    .unwrap();
    assert!(!absent.utc_intervals.is_empty());
    assert!(absent.subset.member_indices().is_empty());
    let trailing = select(
        &fields,
        &space,
        LocalWindow::containing(LocalGrain::Hour, 8000, 1).unwrap(),
        limits(),
        &mut |_| Ok(()),
    )
    .unwrap();
    assert_eq!(trailing.subset.member_indices().len(), 4);
}

#[test]
fn malformed_interval_predicates_and_unknown_axes_are_not_empty_successes() {
    use flow_model::calendar::OffsetInterval;
    let (space, _) = fixture(&[(400, "a")]);
    let interval = |start_utc, end_utc| OffsetInterval {
        start_utc,
        end_utc,
        offset_seconds: 0,
    };
    for intervals in [
        vec![interval(2, 2)],
        vec![interval(3, 2)],
        vec![interval(0, 5), interval(4, 6)],
        vec![interval(5, 7), interval(0, 1)],
    ] {
        assert_eq!(
            select_intervals(&space, "hour", &intervals, limits(), &mut |_| Ok(())),
            Err(Error("INVALID_TIME_WINDOW_INTERVALS"))
        );
    }
    assert_eq!(
        select_intervals(&space, "missing", &[], limits(), &mut |_| Ok(())),
        Err(Error("TIME_AXIS_NOT_IN_SPACE"))
    );
    assert!(
        select_intervals(&space, "hour", &[], limits(), &mut |_| Ok(()))
            .unwrap()
            .member_indices()
            .is_empty()
    );
}

#[test]
fn full_selection_inherits_every_callback_and_exact_binding_without_mutation() {
    let (space, binding) = fixture(&[(400, "a"), (4000, "a")]);
    let before = serde_json::to_vec(&binding).unwrap();
    let fields = binding.fields(limits(), &mut |_| Ok(())).unwrap();
    let window = LocalWindow::containing(LocalGrain::Hour, 4000, 0).unwrap();
    let mut costs = Vec::new();
    let expected = select(&fields, &space, window, limits(), &mut |n| {
        costs.push(n);
        Ok(())
    })
    .unwrap();
    for denied in 0..costs.len() {
        let mut visit = 0;
        assert!(matches!(
            select(&fields, &space, window, limits(), &mut |_| {
                let refuse = visit == denied;
                visit += 1;
                if refuse {
                    Err(Error("RESOURCE_LIMIT"))
                } else {
                    Ok(())
                }
            }),
            Err(Error("RESOURCE_LIMIT"))
        ));
    }
    let cost: usize = costs.iter().sum();
    for allowed in [cost, cost - 1, 0] {
        let mut remaining = allowed;
        let actual = select(&fields, &space, window, limits(), &mut |n| {
            remaining = remaining.checked_sub(n).ok_or(Error("RESOURCE_LIMIT"))?;
            Ok(())
        });
        if allowed == cost {
            assert_eq!(actual.unwrap().subset, expected.subset);
            assert_eq!(remaining, 0);
        } else {
            assert!(matches!(actual, Err(Error("RESOURCE_LIMIT"))));
        }
    }
    let (other, _) = fixture(&[(400, "b")]);
    assert!(matches!(
        select(&fields, &other, window, limits(), &mut |_| Ok(())),
        Err(Error("PARTITION_SPACE_REVISION_MISMATCH"))
    ));
    assert_eq!(serde_json::to_vec(&binding).unwrap(), before);
    assert_eq!(
        select(&fields, &space, window, limits(), &mut |_| Ok(()))
            .unwrap()
            .subset,
        expected.subset
    );
}
