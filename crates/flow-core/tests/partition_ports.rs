use flow_core::partition::{ports::*, window};
use flow_model::{
    Error, Limits,
    asset::{AssetPayload, PartitionSpace},
    partition::{
        PartitionSelection, PinnedSpace,
        time::{InvocationTimePin, TimeAxisBinding, utc_value},
        window::{LocalGrain, LocalWindow},
    },
    workflow::partitions::ports::{AssetSlice, MappedPortInput, TaskOwner, TaskPort},
};
use serde_json::json;
use std::collections::BTreeSet;

const LIMITS: Limits = Limits {
    bytes: 16384,
    nodes: 4096,
    depth: 32,
    integer_digits: 64,
};
const CUT: u64 = 12;

fn id(kind: &str, n: u8) -> String {
    format!("{kind}:sha256:{n:064x}")
}
fn owner(path: &str) -> TaskOwner {
    TaskOwner::new(&id("definition", 1), path, LIMITS).unwrap()
}
fn input(task: &TaskOwner, name: &str) -> TaskPort {
    TaskPort::input(task, name, LIMITS).unwrap()
}
fn output(task: &TaskOwner, name: &str) -> TaskPort {
    TaskPort::asset_output(task, name, LIMITS).unwrap()
}
fn slice(n: u8, partition: Option<PartitionSelection>) -> AssetSlice {
    AssetSlice::new(&id("asset_key", n), partition).unwrap()
}
fn time_space(axis: &str, instants: impl IntoIterator<Item = i64>) -> PinnedSpace {
    let mut members: Vec<_> = instants
        .into_iter()
        .map(|instant| {
            [(
                axis.into(),
                json!({"tag":"int","decimal":instant.to_string()}),
            )]
            .into_iter()
            .collect()
        })
        .collect();
    members.sort_by_key(|m| serde_json::to_vec(m).unwrap());
    let record = AssetPayload::Partitions(PartitionSpace {
        axis_definitions: Default::default(),
        axes: vec![axis.into()],
        members,
    })
    .record(LIMITS)
    .unwrap();
    PinnedSpace::from_record(&record, LIMITS).unwrap()
}

fn binding(space: &PinnedSpace, axis: &str) -> TimeAxisBinding {
    // Pinned TZif: spring forward on day 0 and fall back on day 1 (UTC).
    let mut raw = b"TZif\0".to_vec();
    raw.extend_from_slice(&[0; 15]);
    for count in [0u32, 0, 0, 4, 2, 4] {
        raw.extend_from_slice(&count.to_be_bytes());
    }
    for time in [-86400i32, 7200, 93600, 259200] {
        raw.extend_from_slice(&time.to_be_bytes());
    }
    raw.extend_from_slice(&[0, 1, 0, 0]);
    for (offset, name) in [(0i32, 0u8), (3600, 2)] {
        raw.extend_from_slice(&offset.to_be_bytes());
        raw.extend_from_slice(&[0, name]);
    }
    raw.extend_from_slice(b"X\0Y\0");
    TimeAxisBinding {
        space_revision_id: space.id().into(),
        axis: axis.into(),
        tzif_hex: raw.iter().map(|byte| format!("{byte:02x}")).collect(),
        start_utc: "-86400".into(),
        end_utc: "259200".into(),
    }
}

fn instant(space: &PinnedSpace, axis: &str, index: usize) -> i64 {
    utc_value(&space.space().members[index][axis], &mut |_| Ok(())).unwrap()
}

fn index(space: &PinnedSpace, axis: &str, utc: i64) -> usize {
    (0..space.len())
        .find(|&i| instant(space, axis, i) == utc)
        .unwrap()
}

#[test]
fn independent_hourly_and_unpartitioned_inputs_feed_multiple_daily_outputs() {
    let hourly = time_space("hour", (0..48).map(|hour| hour * 3600));
    let daily = time_space("day", [0, 82800, 172800]);
    let hours = binding(&hourly, "hour");
    let days = binding(&daily, "day");
    let mut meter = |_| Ok(());
    let hour_cal = hours
        .fields(LIMITS, &mut meter)
        .unwrap()
        .compile(&hourly, LIMITS, &mut meter)
        .unwrap();
    let day_cal = days
        .fields(LIMITS, &mut meter)
        .unwrap()
        .compile(&daily, LIMITS, &mut meter)
        .unwrap();
    let hour_pin = InvocationTimePin::from_calendar(
        &id("partition_time_axis", 1),
        &hourly,
        "hour",
        &hour_cal,
        LIMITS,
        &mut meter,
    )
    .unwrap();
    let day_pin = InvocationTimePin::from_calendar(
        &id("partition_time_axis", 2),
        &daily,
        "day",
        &day_cal,
        LIMITS,
        &mut meter,
    )
    .unwrap();
    let day = |utc| {
        PartitionSelection::for_member(&daily, index(&daily, "day", utc), Some(&day_pin)).unwrap()
    };
    let mut pairs = Vec::new();
    for (local, utc, expected) in [(0, 0, 23), (86400, 82800, 25)] {
        let civil = LocalWindow::containing(LocalGrain::Day, local, 0).unwrap();
        let intervals = hour_cal
            .resolve_local_window(civil, LIMITS, &mut meter)
            .unwrap();
        let subset = window::select(&hourly, "hour", &intervals, LIMITS, &mut meter).unwrap();
        assert_eq!(subset.member_indices().len(), expected);
        pairs.extend(
            subset
                .member_indices()
                .iter()
                .map(|&i| (i, day(utc).member_index())),
        );
    }
    let folded = [90000, 93600];
    assert_eq!(
        hour_cal
            .resolve_local_window(
                LocalWindow::containing(LocalGrain::Hour, 93600, 0).unwrap(),
                LIMITS,
                &mut meter
            )
            .unwrap()
            .len(),
        2
    );
    assert!(
        hour_cal
            .resolve_local_window(
                LocalWindow::containing(LocalGrain::Hour, 7200, 0).unwrap(),
                LIMITS,
                &mut meter
            )
            .unwrap()
            .is_empty()
    );
    pairs.sort_unstable();
    let record = AssetPayload::parse("partition_mapping", &json!({
        "source_space_revision_id":hourly.id(), "target_space_revision_id":daily.id(), "pairs":pairs,
    }), LIMITS).unwrap().record(LIMITS).unwrap();
    let relation = record["record_id"].as_str().unwrap();
    let registered = || RegisteredRelation {
        record: &record,
        registered_at: CUT,
    };

    let source = owner("source/hourly");
    let consumer = owner("daily");
    let hours_out = output(&source, "hours");
    let sibling_out = output(&source, "staging");
    let config_out = output(&owner("config"), "settings");
    let daily_out = output(&consumer, "daily");
    let audit_out = output(&consumer, "audit");
    let unused_out = output(&consumer, "unused");
    let hours_in = input(&consumer, "daily"); // direction makes this distinct from daily_out
    let config_in = input(&consumer, "result"); // the ordinary reservation is output-only
    let none_in = input(&consumer, "outside_window");
    let anchors = [day(82800)]; // not the same set/order as either output
    let uncovered = [day(172800)];
    let spec = MappedPortInput {
        input: &hours_in,
        upstream: &hours_out,
        relation_revision: relation,
        anchors: &anchors,
    };
    let hourly_asset = id("asset_key", 1);
    let domains = MappingDomains {
        source_asset_key_id: &hourly_asset,
        source: Domain {
            space: &hourly,
            time: Some(&hour_pin),
        },
        target: Domain {
            space: &daily,
            time: Some(&day_pin),
        },
    };
    let mapped = select_mapped(spec, domains, registered(), CUT, LIMITS, &mut meter).unwrap();
    let none = select_mapped(
        MappedPortInput {
            input: &none_in,
            anchors: &uncovered,
            ..spec
        },
        domains,
        registered(),
        CUT,
        LIMITS,
        &mut meter,
    )
    .unwrap();
    assert!(none.slices().is_empty());
    assert_eq!(mapped.binding().relation_revision, relation);
    assert_eq!(mapped.cut(), CUT);
    assert_eq!(mapped.slices().len(), 25);
    assert!(mapped.slices().windows(2).all(|s| s[0] < s[1]));
    for utc in folded {
        let selection =
            PartitionSelection::for_member(&hourly, index(&hourly, "hour", utc), Some(&hour_pin))
                .unwrap();
        assert!(mapped.slices().contains(&slice(1, Some(selection))));
    }

    let required_config = [slice(2, None)];
    let daily_slices = [slice(3, Some(day(82800))), slice(3, Some(day(0)))];
    let audit_slice = [slice(4, Some(day(0)))];
    let inputs = [
        InputBinding {
            input: &hours_in,
            upstream: &hours_out,
            selection: Selection::Mapped(&mapped),
        },
        InputBinding {
            input: &config_in,
            upstream: &config_out,
            selection: Selection::Exact(&required_config),
        },
        InputBinding {
            input: &none_in,
            upstream: &hours_out,
            selection: Selection::Mapped(&none),
        },
    ];
    let outputs = [
        OutputBinding {
            output: &daily_out,
            slices: &daily_slices,
        },
        OutputBinding {
            output: &audit_out,
            slices: &audit_slice,
        },
        OutputBinding {
            output: &unused_out,
            slices: &[],
        },
    ];
    let declared = [
        &hours_out,
        &sibling_out,
        &config_out,
        &daily_out,
        &audit_out,
        &unused_out,
    ]
    .into_iter()
    .cloned()
    .collect();
    let batch = [InvocationPorts {
        owner: &consumer,
        inputs: &inputs,
        outputs: &outputs,
    }];
    // A sibling port has materialized the missing slice and the correct port
    // will publish it later. Neither is evidence for this exact lookup.
    let history = |cut, port: &TaskPort, slice: &AssetSlice| {
        let missing = slice == &mapped.slices()[0];
        Ok((port == &config_out
            || port == &hours_out && (!missing || cut > CUT)
            || port == &sibling_out && missing)
            .then(|| id("materialization", 1)))
    };
    let planned = plan(&batch, &declared, CUT, 64, &mut { history }).unwrap();
    assert_eq!(planned.cut, CUT);
    assert_eq!(planned.batch[0].outputs[0].slices, daily_slices);
    assert_eq!(planned.batch[0].outputs[1].slices, audit_slice);
    assert!(planned.batch[0].outputs[2].slices.is_empty());
    let Requirements::Required(hours) = &planned.inputs[0][0].requirements else {
        panic!("hour requirements")
    };
    assert_eq!(hours[0], (&mapped.slices()[0], Evidence::Missing));
    assert!(
        hours[1..]
            .iter()
            .all(|(_, evidence)| matches!(evidence, Evidence::Accepted { .. }))
    );
    assert_eq!(
        planned.inputs[0][1].requirements,
        Requirements::Required(vec![(
            &required_config[0],
            Evidence::Accepted {
                materialization_id: id("materialization", 1)
            }
        )])
    );
    assert_eq!(
        planned.inputs[0][2].requirements,
        Requirements::NoDependencies
    );

    let mut unused = |_: u64, _: &TaskPort, _: &AssetSlice| panic!("invalid plan queried history");
    assert_eq!(
        plan(&batch, &declared, CUT + 1, 64, &mut unused).unwrap_err(),
        Error("MAPPED_PORT_SELECTION_MISMATCH")
    );
    for (input, upstream) in [(&none_in, &hours_out), (&hours_in, &sibling_out)] {
        let swapped = [InputBinding {
            input,
            upstream,
            selection: Selection::Mapped(&mapped),
        }];
        let batch = [InvocationPorts {
            owner: &consumer,
            inputs: &swapped,
            outputs: &outputs,
        }];
        assert_eq!(
            plan(&batch, &declared, CUT, 64, &mut unused).unwrap_err(),
            Error("MAPPED_PORT_SELECTION_MISMATCH")
        );
    }

    assert_eq!(
        select_mapped(spec, domains, registered(), CUT - 1, LIMITS, &mut meter).unwrap_err(),
        Error("PORT_RELATION_NOT_AT_CUT")
    );
    let replacement = id("partition_mapping", 4);
    assert_eq!(
        select_mapped(
            MappedPortInput {
                relation_revision: &replacement,
                ..spec
            },
            domains,
            registered(),
            CUT,
            LIMITS,
            &mut meter
        )
        .unwrap_err(),
        Error("PORT_RELATION_NOT_AT_CUT")
    );
    let wrong_anchors =
        [PartitionSelection::for_member(&daily, anchors[0].member_index(), None).unwrap()];
    assert_eq!(
        select_mapped(
            MappedPortInput {
                anchors: &wrong_anchors,
                ..spec
            },
            domains,
            registered(),
            CUT,
            LIMITS,
            &mut meter
        )
        .unwrap_err(),
        Error("TIME_AXIS_SELECTION_MISMATCH")
    );
}

#[test]
fn concrete_cycles_refuse_but_an_earlier_slice_of_the_same_task_is_valid() {
    let task = owner("ordered");
    let out = output(&task, "daily");
    let prev = input(&task, "previous");
    let declared = BTreeSet::from([out.clone()]);
    let days = time_space("day", [0, 86400]);
    let first = [slice(
        1,
        Some(PartitionSelection::for_member(&days, 0, None).unwrap()),
    )];
    let second = [slice(
        1,
        Some(PartitionSelection::for_member(&days, 1, None).unwrap()),
    )];
    let consumes = |slices| {
        [InputBinding {
            input: &prev,
            upstream: &out,
            selection: Selection::Exact(slices),
        }]
    };
    let produces = |slices| {
        [OutputBinding {
            output: &out,
            slices,
        }]
    };
    let first_out = produces(&first);
    let second_out = produces(&second);
    let first_in = consumes(&second);
    let second_in = consumes(&first);
    let older = InvocationPorts {
        owner: &task,
        inputs: &[],
        outputs: &first_out,
    };
    let newer = InvocationPorts {
        owner: &task,
        inputs: &second_in,
        outputs: &second_out,
    };
    let acyclic = [newer, older];
    let mut unused =
        |_: u64, _: &TaskPort, _: &AssetSlice| panic!("no history lookup for planned/cyclic edges");
    let accepted = plan(&acyclic, &declared, CUT, 10, &mut unused).unwrap();
    assert_eq!(
        accepted.inputs[0][0].requirements,
        Requirements::Required(vec![(&first[0], Evidence::Planned { producer_index: 1 })])
    );
    assert_eq!(
        plan(&acyclic, &declared, CUT, 1, &mut unused).unwrap_err(),
        Error("RESOURCE_LIMIT")
    );
    let cyclic = [
        InvocationPorts {
            owner: &task,
            inputs: &first_in,
            outputs: &first_out,
        },
        InvocationPorts {
            owner: &task,
            inputs: &second_in,
            outputs: &second_out,
        },
    ];
    assert_eq!(
        plan(&cyclic, &declared, CUT, 12, &mut unused).unwrap_err(),
        Error("PARTITION_PORT_CYCLE")
    );
}

#[test]
fn ordinary_results_and_wrong_port_names_cannot_satisfy_asset_inputs() {
    let source = owner("source");
    let consumer = owner("consumer");
    let result = TaskPort::result(&source);
    assert_eq!(
        TaskPort::asset_output(&source, result.name(), LIMITS).unwrap_err(),
        Error("RESERVED_RESULT_PORT")
    );
    let port = input(&consumer, "demand");
    let asset = output(&source, "asset");
    let misspelled = output(&source, "assets");
    let declared = [asset.clone(), result.clone()].into_iter().collect();
    let slices = [slice(1, None)];
    for upstream in [&result, &misspelled] {
        let inputs = [InputBinding {
            input: &port,
            upstream,
            selection: Selection::Exact(&slices),
        }];
        let batch = [InvocationPorts {
            owner: &consumer,
            inputs: &inputs,
            outputs: &[],
        }];
        assert_eq!(
            plan(&batch, &declared, CUT, 10, &mut |_, _, _| panic!(
                "invalid upstream lookup"
            ))
            .unwrap_err(),
            Error("UNKNOWN_ASSET_OUTPUT_PORT")
        );
    }
    let inputs = [InputBinding {
        input: &port,
        upstream: &asset,
        selection: Selection::Exact(&slices),
    }];
    let batch = [InvocationPorts {
        owner: &consumer,
        inputs: &inputs,
        outputs: &[],
    }];
    assert_eq!(
        plan(&batch, &declared, CUT, 10, &mut |_, _, _| Ok(Some(id(
            "result", 1
        ))))
        .unwrap_err(),
        Error("INVALID_ASSET_REFERENCE")
    );
}
