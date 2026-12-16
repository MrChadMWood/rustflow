use flow_core::partition::{
    ports::{pins::SubmissionPins, *},
    weekly::{Endpoint, sparse_daily_to_weekly},
    window,
};
use flow_model::{
    Error, Limits,
    asset::{AssetPayload, PartitionSpace},
    native_task::{Invocation, InvocationId, LossPolicy},
    partition::{
        PartitionSelection, PinnedSpace,
        time::{InvocationTimePin, TimeAxisBinding, utc_value},
        window::{LocalGrain, LocalWindow, WeekStart},
    },
    workflow::partitions::ports::{
        AssetSlice, MappedPortInput, MaterializationPin, PortCut, TaskOwner, TaskPort,
    },
};
use serde_json::json;
use std::collections::BTreeSet;

const LIMITS: Limits = Limits {
    bytes: 16384,
    nodes: 4096,
    depth: 32,
    integer_digits: 64,
};
const PIN_LIMITS: Limits = Limits {
    bytes: 65536,
    ..LIMITS
};
const CUT: PortCut<'static> = PortCut {
    namespace: "workspace",
    sequence: 12,
};

fn invocation(task: &str) -> InvocationId {
    InvocationId {
        run: "run".into(),
        revision: "rev".into(),
        task: task.into(),
    }
}

fn evidence(commit: &str, n: u8) -> MaterializationPin {
    MaterializationPin::new(commit, &id("materialization", n)).unwrap()
}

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
    synthetic_binding(space, axis, [-86400, 7200, 93600, 259200])
}

fn synthetic_binding(space: &PinnedSpace, axis: &str, times: [i32; 4]) -> TimeAxisBinding {
    let mut raw = b"TZif\0".to_vec();
    raw.extend_from_slice(&[0; 15]);
    for count in [0u32, 0, 0, 4, 2, 4] {
        raw.extend_from_slice(&count.to_be_bytes());
    }
    for time in times {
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
        start_utc: times[0].to_string(),
        end_utc: times[3].to_string(),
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
fn sunday_week_maps_sparse_daily_slices_at_a_pinned_cut() {
    // Sunday 00:00 starts the week. Two hours later the clock skips an hour.
    // The following Sunday 00:00 is at 860400 UTC, not 864000.
    let times = [-86400, 266400, 2210000, 2300000];
    let days = time_space("day", [172800, 259200, 428400, 774000, 860400]);
    let weeks = time_space("week", [259200, 860400, 1465200]);
    let day_binding = synthetic_binding(&days, "day", times);
    let week_binding = synthetic_binding(&weeks, "week", times);
    let mut meter = |_| Ok(());
    let relation = sparse_daily_to_weekly(
        Endpoint {
            space: &days,
            time: day_binding.fields(LIMITS, &mut meter).unwrap(),
        },
        Endpoint {
            space: &weeks,
            time: week_binding.fields(LIMITS, &mut meter).unwrap(),
        },
        WeekStart::Sunday,
        LIMITS,
        &mut meter,
    )
    .unwrap();
    let mut expected = [
        (259200, 259200),
        (428400, 259200),
        (774000, 259200),
        (860400, 860400),
    ]
    .map(|(day, week)| (index(&days, "day", day), index(&weeks, "week", week)));
    expected.sort_unstable();
    assert_eq!(relation.pairs(), expected);

    let record = AssetPayload::parse(
        "partition_mapping",
        &serde_json::to_value(&relation).unwrap(),
        LIMITS,
    )
    .unwrap()
    .record(LIMITS)
    .unwrap();
    let calendar = day_binding
        .fields(LIMITS, &mut meter)
        .unwrap()
        .compile(&days, LIMITS, &mut meter)
        .unwrap();
    let window = LocalWindow::containing_week(WeekStart::Sunday, 500000).unwrap();
    assert_eq!((window.start(), window.end()), (259200, 864000));
    let intervals = calendar
        .resolve_local_window_unique_boundaries(window, LIMITS, &mut meter)
        .unwrap();
    assert_eq!(
        intervals
            .iter()
            .map(|i| (i.start_utc, i.end_utc, i.offset_seconds))
            .collect::<Vec<_>>(),
        [(259200, 266400, 0), (266400, 860400, 3600)]
    );
    assert_eq!(860400 - 259200, 167 * 3600);

    let mut pin = |binding: &TimeAxisBinding, space| {
        let record = AssetPayload::TimeAxis(binding.clone())
            .record(LIMITS)
            .unwrap();
        InvocationTimePin::from_calendar(
            record["record_id"].as_str().unwrap(),
            space,
            &binding.axis,
            &calendar,
            LIMITS,
            &mut meter,
        )
        .unwrap()
    };
    let day_pin = pin(&day_binding, &days);
    let week_pin = pin(&week_binding, &weeks);
    let source = owner("source/daily");
    let consumer = owner("weekly");
    let upstream = output(&source, "days");
    let input = input(&consumer, "days");
    let empty_input = TaskPort::input(&consumer, "empty_week", LIMITS).unwrap();
    let asset = id("asset_key", 1);
    let anchors =
        [
            PartitionSelection::for_member(&weeks, index(&weeks, "week", 259200), Some(&week_pin))
                .unwrap(),
        ];
    let domains = MappingDomains {
        source_asset_key_id: &asset,
        source: Domain {
            space: &days,
            time: Some(&day_pin),
        },
        target: Domain {
            space: &weeks,
            time: Some(&week_pin),
        },
    };
    let spec = MappedPortInput {
        input: &input,
        upstream: &upstream,
        relation_revision: record["record_id"].as_str().unwrap(),
        anchors: &anchors,
    };
    let registered = || RegisteredRelation {
        namespace: CUT.namespace,
        record: &record,
        registered_at: CUT.sequence,
    };
    let mapped = select_mapped(spec, domains, registered(), CUT, LIMITS, &mut meter).unwrap();
    let empty_anchors =
        [
            PartitionSelection::for_member(&weeks, index(&weeks, "week", 1465200), Some(&week_pin))
                .unwrap(),
        ];
    let empty = select_mapped(
        MappedPortInput {
            input: &empty_input,
            anchors: &empty_anchors,
            ..spec
        },
        domains,
        registered(),
        CUT,
        LIMITS,
        &mut meter,
    )
    .unwrap();
    assert!(empty.slices().is_empty());
    let expected = [259200, 428400, 774000].map(|day| {
        slice(
            1,
            Some(
                PartitionSelection::for_member(&days, index(&days, "day", day), Some(&day_pin))
                    .unwrap(),
            ),
        )
    });
    assert_eq!(mapped.slices(), expected);
    assert_eq!(
        select_mapped(
            spec,
            domains,
            registered(),
            PortCut {
                sequence: CUT.sequence - 1,
                ..CUT
            },
            LIMITS,
            &mut meter
        )
        .unwrap_err(),
        Error("PORT_RELATION_NOT_AT_CUT"),
    );

    let bindings = [
        InputBinding {
            input: &input,
            upstream: &upstream,
            selection: Selection::Mapped(&mapped),
        },
        InputBinding {
            input: &empty_input,
            upstream: &upstream,
            selection: Selection::Mapped(&empty),
        },
    ];
    let first = invocation("weekly");
    let second = invocation("weekly-overlap");
    let batch = [&first, &second].map(|id| InvocationPorts {
        invocation: id,
        owner: &consumer,
        inputs: &bindings,
        outputs: &[],
    });
    let declared = BTreeSet::from([upstream.clone()]);
    let plan = plan(&batch, &declared, CUT, 32, &mut |cut, port, slice| {
        assert_eq!(cut, CUT);
        assert_eq!(port, &upstream);
        assert!(expected.contains(slice));
        Ok((slice != &expected[1]).then(|| evidence("accepted", 1)))
    })
    .unwrap();
    assert_eq!(
        plan.inputs()[0][0].requirements,
        Requirements::Required(vec![
            (&expected[0], Evidence::Accepted(evidence("accepted", 1))),
            (&expected[1], Evidence::Missing),
            (&expected[2], Evidence::Accepted(evidence("accepted", 1))),
        ])
    );
    assert_eq!(
        plan.inputs()[0][1].requirements,
        Requirements::NoDependencies
    );

    use condition::{Activity, Decision, Quantifier, SliceFacts, Truth};
    let mut reads = 0;
    let mut facts = |cut, _, item: &AssetSlice, evidence: &Evidence<'_>| {
        reads += 1;
        Ok(SliceFacts {
            cut,
            absence_proven: matches!(evidence, Evidence::Missing),
            materialized_at: (item == &expected[0]).then_some(CUT.sequence),
            activity: if item == &expected[1] {
                Activity::Unknown
            } else {
                Activity::Idle
            },
        })
    };
    let since = PortCut {
        sequence: CUT.sequence - 1,
        ..CUT
    };
    let report = condition::explain(&plan, since, &mut facts).unwrap();
    assert_eq!(reads, 3);
    assert_eq!(report.inputs()[0].candidates, [0, 1, 2]);
    assert_eq!(report.inputs()[2].candidates, [0, 1, 2]);
    assert_eq!(
        report.eligible().map(|row| row.slice).collect::<Vec<_>>(),
        [&expected[0]]
    );
    assert_eq!(report.candidates()[1].decision, Decision::UnknownActivity);
    assert_eq!(
        report.candidates()[2].decision,
        Decision::UnknownAcceptanceOrder
    );
    let ready = |candidate: &condition::Candidate<'_>| {
        candidate
            .missing()
            .or(candidate.newly_accepted())
            .and(!candidate.in_flight())
    };
    assert_eq!(
        report.candidates().iter().map(ready).collect::<Vec<_>>(),
        [Truth::True, Truth::Unknown, Truth::Unknown]
    );
    assert_eq!(
        report.quantify_input(0, Quantifier::Any, ready),
        Some(Truth::True)
    );
    assert_eq!(
        report.quantify_input(2, Quantifier::All, ready),
        Some(Truth::Unknown)
    );
    assert_eq!(
        report.quantify_input(0, Quantifier::All, condition::Candidate::missing),
        Some(Truth::False)
    );
    assert_eq!(
        report.quantify_input(1, Quantifier::Any, ready),
        Some(Truth::False)
    );
    assert_eq!(
        report.quantify_input(1, Quantifier::All, ready),
        Some(Truth::True)
    );
    assert_eq!(
        report.quantify_input(report.inputs().len(), Quantifier::All, ready),
        None
    );
    let active = condition::explain(&plan, since, |cut, _, item, evidence| {
        Ok(SliceFacts {
            cut,
            absence_proven: matches!(evidence, Evidence::Missing),
            materialized_at: (item == &expected[0]).then_some(CUT.sequence),
            activity: Activity::InFlight {
                reference: "reservation",
            },
        })
    })
    .unwrap();
    assert_eq!(active.candidates()[1].missing(), Truth::True);
    assert_eq!(active.candidates()[1].decision, Decision::FalseInFlight);
    assert_eq!(
        active.quantify_input(0, Quantifier::Any, ready),
        Some(Truth::False)
    );
    assert_eq!(
        condition::explain(
            &plan,
            PortCut {
                namespace: "foreign",
                ..since
            },
            |_, _, _, _| unreachable!()
        ),
        Err(Error("MAPPED_CONDITION_BASELINE_MISMATCH"))
    );
    assert_eq!(
        condition::explain(&plan, since, |_, _, _, _| Ok(SliceFacts {
            cut: since,
            absence_proven: false,
            materialized_at: None,
            activity: Activity::Idle,
        })),
        Err(Error("MAPPED_CONDITION_CUT_MISMATCH"))
    );
    assert_eq!(
        condition::explain(&plan, since, |cut, _, _, _| Ok(SliceFacts {
            cut,
            absence_proven: false,
            materialized_at: Some(cut.sequence + 1),
            activity: Activity::Idle,
        })),
        Err(Error("MAPPED_CONDITION_CONTRADICTORY_EVIDENCE"))
    );
}

#[test]
fn sparse_weekly_compilation_refuses_unproven_or_misaligned_domains() {
    let times = [-86400, 266400, 1600000, 1728000];
    let days = time_space("day", [259200, 428400]);
    let weeks = time_space("week", [259200, 860400]);
    let compile = |days, weeks, from: &TimeAxisBinding, to: &TimeAxisBinding| {
        let mut meter = |_| Ok(());
        sparse_daily_to_weekly(
            Endpoint {
                space: days,
                time: from.fields(LIMITS, &mut meter).unwrap(),
            },
            Endpoint {
                space: weeks,
                time: to.fields(LIMITS, &mut meter).unwrap(),
            },
            WeekStart::Sunday,
            LIMITS,
            &mut meter,
        )
    };
    let day_binding = synthetic_binding(&days, "day", times);
    let week_binding = synthetic_binding(&weeks, "week", times);
    let off_grid = time_space("day", [262800]);
    assert_eq!(
        compile(&off_grid, &weeks, &day_binding, &week_binding),
        Err(Error("PARTITION_SPACE_REVISION_MISMATCH"))
    );
    assert_eq!(
        compile(
            &off_grid,
            &weeks,
            &synthetic_binding(&off_grid, "day", times),
            &week_binding
        ),
        Err(Error("EXPECTED_DAY_START"))
    );
    // The second week really is declared, but has no daily members.
    let sparse = compile(&days, &weeks, &day_binding, &week_binding).unwrap();
    assert_eq!(sparse.pairs(), &[(0, 0), (1, 0)]);

    let wrong_week = time_space("week", [345600]);
    assert_eq!(
        compile(
            &days,
            &wrong_week,
            &day_binding,
            &synthetic_binding(&wrong_week, "week", times)
        ),
        Err(Error("EXPECTED_WEEK_START"))
    );
    let shorter = |binding: &TimeAxisBinding| TimeAxisBinding {
        end_utc: "1400000".into(),
        ..binding.clone()
    };
    assert_eq!(
        compile(&days, &weeks, &day_binding, &shorter(&week_binding)),
        Err(Error("WEEKLY_CALENDAR_MISMATCH"))
    );
    assert_eq!(
        compile(
            &days,
            &weeks,
            &shorter(&day_binding),
            &shorter(&week_binding)
        ),
        Err(Error("CALENDAR_HORIZON_UNPROVEN"))
    );
    let midnight_gap = [-86400, 345600, 1600000, 1728000];
    assert_eq!(
        compile(
            &days,
            &weeks,
            &synthetic_binding(&days, "day", midnight_gap),
            &synthetic_binding(&weeks, "week", midnight_gap),
        ),
        Err(Error("NONEXISTENT_CALENDAR_BOUNDARY"))
    );
    let midnight_fold = [-86400, 0, 345600, 1728000];
    let folded_weeks = time_space("week", [255600, 864000]);
    assert_eq!(
        compile(
            &days,
            &folded_weeks,
            &synthetic_binding(&days, "day", midnight_fold),
            &synthetic_binding(&folded_weeks, "week", midnight_fold),
        ),
        Err(Error("AMBIGUOUS_CALENDAR_BOUNDARY"))
    );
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
        namespace: CUT.namespace,
        record: &record,
        registered_at: CUT.sequence,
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
    let named_hours = TaskPort::named_output(&source, hours_out.name(), LIMITS).unwrap();
    assert_eq!(
        select_mapped(
            MappedPortInput {
                upstream: &named_hours,
                ..spec
            },
            domains,
            registered(),
            CUT,
            LIMITS,
            &mut |_| panic!("named return reached mapping")
        )
        .unwrap_err(),
        Error("EXPECTED_ASSET_OUTPUT_PORT")
    );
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
    let daily_invocation = invocation("daily");
    let batch = [InvocationPorts {
        invocation: &daily_invocation,
        owner: &consumer,
        inputs: &inputs,
        outputs: &outputs,
    }];
    // A sibling port has materialized the missing slice and the correct port
    // will publish it later. Neither is evidence for this exact lookup.
    let history = |cut: PortCut<'_>, port: &TaskPort, slice: &AssetSlice| {
        assert_eq!(cut.namespace, CUT.namespace);
        let missing = slice == &mapped.slices()[0];
        Ok((port == &config_out
            || port == &hours_out && (!missing || cut.sequence > CUT.sequence)
            || port == &sibling_out && missing)
            .then(|| evidence("accepted", 1)))
    };
    let planned = plan(&batch, &declared, CUT, 64, &mut { history }).unwrap();
    assert_eq!(planned.basis(), PortPlanBasis::AtCut(CUT));
    assert_eq!(
        plan_new_submission(&batch, &declared, CUT.namespace, 64).unwrap_err(),
        Error("PORT_MAPPING_REQUIRES_CUT")
    );
    assert_eq!(planned.batch()[0].outputs[0].slices, daily_slices);
    assert_eq!(planned.batch()[0].outputs[1].slices, audit_slice);
    assert!(planned.batch()[0].outputs[2].slices.is_empty());
    let Requirements::Required(hours) = &planned.inputs()[0][0].requirements else {
        panic!("hour requirements")
    };
    assert_eq!(hours[0], (&mapped.slices()[0], Evidence::Missing));
    assert!(
        hours[1..]
            .iter()
            .all(|(_, evidence)| matches!(evidence, Evidence::Accepted(_)))
    );
    assert_eq!(
        planned.inputs()[0][1].requirements,
        Requirements::Required(vec![(
            &required_config[0],
            Evidence::Accepted(evidence("accepted", 1))
        )])
    );
    assert_eq!(
        planned.inputs()[0][2].requirements,
        Requirements::NoDependencies
    );
    let pins = SubmissionPins::prepare(&planned, PIN_LIMITS).unwrap();
    let mut retained = flow_model::json::parse(pins.canonical_bytes(), PIN_LIMITS).unwrap();
    let mut cross_kind = retained.clone();
    let upstream = &mut cross_kind["invocations"][0]["asset_inputs"][0]["upstream"];
    assert_eq!(
        *upstream,
        json!({"direction":"output","name":"hours","owner":source})
    );
    *upstream = serde_json::to_value(&named_hours).unwrap();
    let cross_kind = flow_model::identity::canonical(&cross_kind, PIN_LIMITS).unwrap();
    assert_eq!(
        pins.verify_retained(&cross_kind),
        Err(Error("PORT_PINS_MISMATCH"))
    );
    assert_eq!(
        retained["invocations"][0]["asset_inputs"][1]["selection"],
        json!({"state":"no_dependencies"})
    );
    let input = &mut retained["invocations"][0]["asset_inputs"][0];
    assert_eq!(input["mapping"]["relation_revision"], relation);
    assert_eq!(
        input["selection"]["slices"][0]["evidence"]["state"],
        "missing"
    );
    input["selection"]["slices"][0]["evidence"] =
        input["selection"]["slices"][1]["evidence"].clone();
    let fabricated = flow_model::identity::canonical(&retained, PIN_LIMITS).unwrap();
    assert_eq!(
        pins.verify_retained(&fabricated),
        Err(Error("PORT_PINS_MISMATCH"))
    );
    let mut reordered = flow_model::json::parse(pins.canonical_bytes(), PIN_LIMITS).unwrap();
    reordered["invocations"][0]["asset_outputs"][1]["slices"]
        .as_array_mut()
        .unwrap()
        .reverse();
    let reordered = flow_model::identity::canonical(&reordered, PIN_LIMITS).unwrap();
    assert_eq!(
        pins.verify_retained(&reordered),
        Err(Error("PORT_PINS_MISMATCH"))
    );

    let mut unused =
        |_: PortCut<'_>, _: &TaskPort, _: &AssetSlice| panic!("invalid plan queried history");
    assert_eq!(
        plan(
            &batch,
            &declared,
            PortCut {
                sequence: CUT.sequence + 1,
                ..CUT
            },
            64,
            &mut unused
        )
        .unwrap_err(),
        Error("MAPPED_PORT_SELECTION_MISMATCH")
    );
    for (input, upstream) in [(&none_in, &hours_out), (&hours_in, &sibling_out)] {
        let swapped = [InputBinding {
            input,
            upstream,
            selection: Selection::Mapped(&mapped),
        }];
        let batch = [InvocationPorts {
            invocation: &daily_invocation,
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
        select_mapped(
            spec,
            domains,
            registered(),
            PortCut {
                sequence: CUT.sequence - 1,
                ..CUT
            },
            LIMITS,
            &mut meter
        )
        .unwrap_err(),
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
    let first_invocation = invocation("first");
    let second_invocation = invocation("second");
    let older = InvocationPorts {
        invocation: &first_invocation,
        owner: &task,
        inputs: &[],
        outputs: &first_out,
    };
    let newer = InvocationPorts {
        invocation: &second_invocation,
        owner: &task,
        inputs: &second_in,
        outputs: &second_out,
    };
    let acyclic = [newer, older];
    let mut unused = |_: PortCut<'_>, _: &TaskPort, _: &AssetSlice| {
        panic!("no history lookup for planned/cyclic edges")
    };
    let accepted = plan(&acyclic, &declared, CUT, 10, &mut unused).unwrap();
    assert_eq!(
        accepted.inputs()[0][0].requirements,
        Requirements::Required(vec![(
            &first[0],
            Evidence::Planned {
                producer: &first_invocation
            }
        )])
    );
    let pins = SubmissionPins::prepare(&accepted, LIMITS).unwrap();
    let new_submission = plan_new_submission(&acyclic, &declared, CUT.namespace, 10).unwrap();
    let new_pins = SubmissionPins::prepare(&new_submission, LIMITS).unwrap();
    let new_body = flow_model::json::parse(new_pins.canonical_bytes(), LIMITS).unwrap();
    assert!(new_body.get("cut").is_none());
    assert_eq!(new_body["format"], "rustflow/new-submission-port-pins/v1");
    let exact =
        &new_body["invocations"][1]["asset_inputs"][0]["selection"]["slices"][0]["evidence"];
    assert_eq!(*exact, json!({"state":"planned","pin":first_invocation}));
    assert_ne!(new_pins.digest(), pins.digest());
    assert_eq!(
        plan_new_submission(&acyclic[..1], &declared, CUT.namespace, 10).unwrap_err(),
        Error("PORT_DEPENDENCY_OUTSIDE_SUBMISSION")
    );
    let reversed = [
        InvocationPorts {
            invocation: &first_invocation,
            owner: &task,
            inputs: &[],
            outputs: &first_out,
        },
        InvocationPorts {
            invocation: &second_invocation,
            owner: &task,
            inputs: &second_in,
            outputs: &second_out,
        },
    ];
    let restored = plan(&reversed, &declared, CUT, 10, &mut unused).unwrap();
    let restored_pins = SubmissionPins::prepare(&restored, LIMITS).unwrap();
    assert_eq!(pins.digest(), restored_pins.digest());
    restored_pins
        .verify_retained(pins.canonical_bytes())
        .unwrap();
    let at_new_cut = plan(
        &reversed,
        &declared,
        PortCut {
            sequence: CUT.sequence + 1,
            ..CUT
        },
        10,
        &mut unused,
    )
    .unwrap();
    assert_ne!(
        pins.digest(),
        SubmissionPins::prepare(&at_new_cut, LIMITS)
            .unwrap()
            .digest()
    );
    assert!(matches!(
        SubmissionPins::prepare(
            &accepted,
            Limits {
                bytes: pins.canonical_bytes().len() - 1,
                ..LIMITS
            }
        ),
        Err(Error("RESOURCE_LIMIT"))
    ));
    assert!(matches!(
        SubmissionPins::prepare(&accepted, Limits { nodes: 1, ..LIMITS }),
        Err(Error("RESOURCE_LIMIT"))
    ));

    let base = flow_model::identity::blob_digest(b"ordinary inputs");
    let ordinary_contract = flow_model::identity::blob_digest(b"ordinary output contract");
    let submitted = Invocation {
        id: second_invocation.clone(),
        definition: flow_model::identity::blob_digest(b"definition"),
        inputs: pins.bind_inputs(&second_invocation, &base).unwrap(),
        output_contract: ordinary_contract,
        loss_policy: LossPolicy::Hold,
    };
    assert!(submitted.is_valid());
    restored_pins
        .verify_invocation_inputs(CUT.namespace, &submitted, &base)
        .unwrap();
    assert!(
        restored_pins
            .verify_invocation_inputs("other-workspace", &submitted, &base)
            .is_err()
    );
    let other = Invocation {
        id: first_invocation.clone(),
        ..submitted
    };
    assert!(
        restored_pins
            .verify_invocation_inputs(CUT.namespace, &other, &base)
            .is_err()
    );
    assert_eq!(
        plan(&acyclic, &declared, CUT, 1, &mut unused).unwrap_err(),
        Error("RESOURCE_LIMIT")
    );
    let cyclic = [
        InvocationPorts {
            invocation: &first_invocation,
            owner: &task,
            inputs: &first_in,
            outputs: &first_out,
        },
        InvocationPorts {
            invocation: &second_invocation,
            owner: &task,
            inputs: &second_in,
            outputs: &second_out,
        },
    ];
    assert_eq!(
        plan(&cyclic, &declared, CUT, 12, &mut unused).unwrap_err(),
        Error("PARTITION_PORT_CYCLE")
    );
    assert_eq!(
        plan_new_submission(&cyclic, &declared, CUT.namespace, 12).unwrap_err(),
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
    let named = TaskPort::named_output(&source, asset.name(), LIMITS).unwrap();
    let misspelled = output(&source, "assets");
    let declared = [asset.clone(), result.clone(), named.clone()]
        .into_iter()
        .collect();
    let consumer_invocation = invocation("consumer");
    let slices = [slice(1, None)];
    for upstream in [&result, &named, &misspelled] {
        let inputs = [InputBinding {
            input: &port,
            upstream,
            selection: Selection::Exact(&slices),
        }];
        let batch = [InvocationPorts {
            invocation: &consumer_invocation,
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
        assert_eq!(
            plan_new_submission(&batch, &declared, CUT.namespace, 10).unwrap_err(),
            Error("UNKNOWN_ASSET_OUTPUT_PORT")
        );
    }
    let source_invocation = invocation("source");
    let produced = [OutputBinding {
        output: &named,
        slices: &slices,
    }];
    let with_named_output = [InvocationPorts {
        invocation: &source_invocation,
        owner: &source,
        inputs: &[],
        outputs: &produced,
    }];
    assert_eq!(
        plan(
            &with_named_output,
            &declared,
            CUT,
            10,
            &mut |_, _, _| panic!("no inputs")
        )
        .unwrap_err(),
        Error("INVALID_ASSET_OUTPUT_BINDING")
    );
    assert_eq!(
        plan_new_submission(&with_named_output, &declared, CUT.namespace, 10).unwrap_err(),
        Error("INVALID_ASSET_OUTPUT_BINDING")
    );
    let inputs = [InputBinding {
        input: &port,
        upstream: &asset,
        selection: Selection::Exact(&slices),
    }];
    let batch = [InvocationPorts {
        invocation: &consumer_invocation,
        owner: &consumer,
        inputs: &inputs,
        outputs: &[],
    }];
    assert_eq!(
        plan(&batch, &declared, CUT, 10, &mut |_, _, _| {
            MaterializationPin::new("accepted", &id("result", 1)).map(Some)
        })
        .unwrap_err(),
        Error("INVALID_ASSET_REFERENCE")
    );
}

#[test]
fn canonical_v1_uses_an_exact_decimal_cut_and_domain_separated_digest() {
    let task = owner("scope/node");
    let inv = invocation("node");
    let batch = [InvocationPorts {
        invocation: &inv,
        owner: &task,
        inputs: &[],
        outputs: &[],
    }];
    let cut = PortCut {
        sequence: i64::MAX as u64,
        ..CUT
    };
    let planned = plan(&batch, &BTreeSet::new(), cut, 1, &mut |_, _, _| {
        panic!("no inputs")
    })
    .unwrap();
    let pins = SubmissionPins::prepare(&planned, LIMITS).unwrap();
    let expected = concat!(
        r#"{"cut":"9223372036854775807","format":"rustflow/exact-port-pins/v1","invocations":[{"asset_inputs":[],"asset_outputs":[],"invocation":{"revision":"rev","run":"run","task":"node"},"owner":{"definition_id":"definition:sha256:"#,
        "0000000000000000000000000000000000000000000000000000000000000001",
        r#"","task_path":"scope/node"}}],"namespace":"workspace"}"#,
    );
    assert_eq!(pins.canonical_bytes(), expected.as_bytes());
    assert_eq!(
        pins.digest(),
        flow_model::identity::blob_digest(
            format!("rustflow/exact-port-pins/v1\0{expected}").as_bytes()
        )
    );
    let padded = format!("{expected}\n");
    assert_eq!(
        pins.verify_retained(padded.as_bytes()),
        Err(Error("PORT_PINS_MISMATCH"))
    );
}
