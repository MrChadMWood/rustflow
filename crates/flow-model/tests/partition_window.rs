use flow_model::{
    Error, Limits,
    calendar::PinnedCalendar,
    partition::window::{LocalGrain, LocalWindow, TimeWindowQuery, WeekStart},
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

#[test]
fn civil_week_boundaries_use_the_declared_weekday_including_before_epoch() {
    for (weekday, anchor, start, end) in [
        (WeekStart::Sunday, -1, -345600, 259200),
        (WeekStart::Sunday, 259199, -345600, 259200),
        (WeekStart::Sunday, 259200, 259200, 864000),
        (WeekStart::Monday, 259200, -259200, 345600),
        (WeekStart::Thursday, 0, 0, 604800),
    ] {
        let window = LocalWindow::containing_week(weekday, anchor).unwrap();
        assert_eq!((window.start(), window.end()), (start, end));
    }
    for anchor in [i64::MIN, i64::MAX] {
        assert_eq!(
            LocalWindow::containing_week(WeekStart::Sunday, anchor),
            Err(Error("INVALID_TIME_WINDOW"))
        );
    }
}

fn tzif(times: &[i32], offsets: &[i32], kinds: &[u8]) -> Vec<u8> {
    assert_eq!(times.len(), kinds.len());
    let mut raw = b"TZif\0".to_vec();
    raw.extend_from_slice(&[0; 15]);
    for count in [
        0,
        0,
        0,
        times.len() as u32,
        offsets.len() as u32,
        offsets.len() as u32 * 2,
    ] {
        raw.extend_from_slice(&count.to_be_bytes());
    }
    for time in times {
        raw.extend_from_slice(&time.to_be_bytes());
    }
    raw.extend_from_slice(kinds);
    for (index, offset) in offsets.iter().enumerate() {
        raw.extend_from_slice(&offset.to_be_bytes());
        raw.extend_from_slice(&[0, index as u8 * 2]);
    }
    for _ in offsets {
        raw.extend_from_slice(b"X\0");
    }
    raw
}

fn calendar(times: &[i32], offsets: &[i32], kinds: &[u8]) -> PinnedCalendar {
    PinnedCalendar::from_tzif(
        &tzif(times, offsets, kinds),
        i64::from(times[0]),
        i64::from(*times.last().unwrap()),
        limits(),
        &mut |_| Ok(()),
    )
    .unwrap()
}

#[test]
fn civil_slots_use_euclidean_alignment_and_checked_final_endpoints() {
    for (anchor, preceding, start, end) in [
        (-3601, 0, -7200, -3600),
        (-3600, 0, -3600, 0),
        (-1, 1, -7200, 0),
        (0, 0, 0, 3600),
        (3599, 2, -7200, 3600),
        (3600, 1, 0, 7200),
    ] {
        let window = LocalWindow::containing(LocalGrain::Hour, anchor, preceding).unwrap();
        assert_eq!((window.start(), window.end()), (start, end));
    }
    let day = LocalWindow::containing(LocalGrain::Day, -1, 1).unwrap();
    assert_eq!((day.start(), day.end()), (-172800, 0));
    for (anchor, preceding) in [(0, -1), (i64::MAX, 0), (i64::MIN, 0), (0, i64::MAX)] {
        assert_eq!(
            LocalWindow::containing(LocalGrain::Hour, anchor, preceding),
            Err(Error("INVALID_TIME_WINDOW"))
        );
    }
    // Duration is not a structural node allocation or per-slot enumeration.
    assert!(LocalWindow::containing(LocalGrain::Day, 0, 1_000_000).is_ok());
}

#[test]
fn whole_window_query_is_strict_and_bounds_do_not_mutate_candidates() {
    let input = json!({"axis_binding_id":format!("partition_time_axis:sha256:{}", "a".repeat(64)),
        "grain":"HOUR","anchor_local_seconds":"-1","preceding_grains":"2"});
    let before = input.clone();
    let size = serde_json::to_vec(&input).unwrap().len();
    let exact = Limits {
        bytes: size,
        nodes: 5,
        depth: 1,
        ..limits()
    };
    let mut calls = 0;
    let parsed = TimeWindowQuery::parse(&input, exact, &mut |_| {
        calls += 1;
        Ok(())
    })
    .unwrap();
    assert_eq!((parsed.window.start(), parsed.window.end()), (-10800, 0));
    for short in [
        Limits {
            bytes: size - 1,
            ..exact
        },
        Limits { nodes: 4, ..exact },
        Limits { depth: 0, ..exact },
    ] {
        assert!(TimeWindowQuery::parse(&input, short, &mut |_| Ok(())).is_err());
    }
    for denied in 0..calls {
        let mut visit = 0;
        assert!(matches!(
            TimeWindowQuery::parse(&input, exact, &mut |_| {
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
    for field in [
        "axis_binding_id",
        "grain",
        "anchor_local_seconds",
        "preceding_grains",
    ] {
        let mut missing = input.clone();
        missing.as_object_mut().unwrap().remove(field);
        assert!(TimeWindowQuery::parse(&missing, limits(), &mut |_| Ok(())).is_err());
        missing[field] = Value::Null;
        assert!(TimeWindowQuery::parse(&missing, limits(), &mut |_| Ok(())).is_err());
    }
    for (field, invalid) in [
        ("grain", json!("WEEK")),
        ("preceding_grains", json!("-1")),
        ("preceding_grains", json!(2)),
        ("anchor_local_seconds", json!("01")),
    ] {
        let mut candidate = input.clone();
        candidate[field] = invalid;
        assert!(TimeWindowQuery::parse(&candidate, limits(), &mut |_| Ok(())).is_err());
    }
    let mut extra = input.clone();
    extra["latest"] = json!(true);
    assert!(TimeWindowQuery::parse(&extra, limits(), &mut |_| Ok(())).is_err());
    assert_eq!(input, before);
}

#[test]
fn calendar_days_keep_23_25_hours_gaps_and_three_fold_branches() {
    for (offsets, kinds, hours) in [([0, 3600], [0, 1, 1], 23), ([3600, 0], [0, 1, 1], 25)] {
        let calendar = calendar(&[0, 93600, 345600], &offsets, &kinds);
        let day = LocalWindow::containing(LocalGrain::Day, 100000, 0).unwrap();
        let spans = calendar
            .resolve_local_window(day, limits(), &mut |_| Ok(()))
            .unwrap();
        assert_eq!(
            spans.iter().map(|s| s.end_utc - s.start_utc).sum::<i64>(),
            hours * 3600
        );
        assert_eq!(spans.len(), 2); // Keep the transition boundary.
    }
    let gap = calendar(&[-20000, 0, 20000], &[0, 3600], &[0, 1, 1]);
    let hour = LocalWindow::containing(LocalGrain::Hour, 0, 0).unwrap();
    assert!(
        gap.resolve_local_window(hour, limits(), &mut |_| Ok(()))
            .unwrap()
            .is_empty()
    );
    let triple = calendar(
        &[-20000, 3600, 7200, 20000],
        &[7200, 3600, 0],
        &[0, 1, 2, 2],
    );
    let hour = LocalWindow::containing(LocalGrain::Hour, 8000, 0).unwrap();
    let spans = triple
        .resolve_local_window(hour, limits(), &mut |_| Ok(()))
        .unwrap();
    assert_eq!(
        spans
            .iter()
            .map(|s| (s.start_utc, s.end_utc, s.offset_seconds))
            .collect::<Vec<_>>(),
        vec![(0, 3600, 7200), (3600, 7200, 3600), (7200, 10800, 0)]
    );
    let half = calendar(&[-20000, 0, 20000], &[0, 1800], &[0, 1, 1]);
    let hour = LocalWindow::containing(LocalGrain::Hour, 0, 0).unwrap();
    assert_eq!(
        half.resolve_local_window(hour, limits(), &mut |_| Ok(()))
            .unwrap()[0]
            .end_utc,
        1800
    );
}

#[test]
fn interval_selection_matches_independent_complete_utc_enumeration() {
    let mut random = 17u64;
    for _ in 0..64 {
        let mut next = || {
            random = random.wrapping_mul(6364136223846793005).wrapping_add(1);
            (random >> 32) as i64
        };
        let offsets = [
            ((next() % 5) - 2) as i32 * 900,
            ((next() % 5) - 2) as i32 * 900,
            ((next() % 5) - 2) as i32 * 900,
        ];
        let times = [-20000, -2000, 4000, 20000];
        let calendar = calendar(&times, &offsets, &[0, 1, 2, 2]);
        let window =
            LocalWindow::containing(LocalGrain::Hour, next() % 10000 - 5000, next() % 2).unwrap();
        let intervals = calendar
            .resolve_local_window(window, limits(), &mut |_| Ok(()))
            .unwrap();
        let mut actual = Vec::new();
        for interval in &intervals {
            for utc in interval.start_utc..interval.end_utc {
                actual.push((utc, interval.offset_seconds));
            }
        }
        let mut reference = Vec::new();
        for utc in -20000i64..20000 {
            let offset = if utc < -2000 {
                offsets[0]
            } else if utc < 4000 {
                offsets[1]
            } else {
                offsets[2]
            };
            let local = utc + i64::from(offset);
            if window.start() <= local && local < window.end() {
                reference.push((utc, offset));
            }
        }
        assert_eq!(actual, reference);
    }
}

#[test]
fn representable_windows_near_i64_edges_keep_nonzero_offset_and_half_open_bounds() {
    for (start, end, offset) in [
        (i64::MIN + 3600, i64::MIN + 90000, 3600i32),
        (i64::MAX - 90000, i64::MAX - 3600, -3600i32),
    ] {
        let raw = tzif(&[], &[offset], &[]);
        let calendar =
            PinnedCalendar::from_tzif(&raw, start, end, limits(), &mut |_| Ok(())).unwrap();
        let anchor = start + 20000;
        let window = LocalWindow::containing(LocalGrain::Hour, anchor, 0).unwrap();
        let intervals = calendar
            .resolve_local_window(window, limits(), &mut |_| Ok(()))
            .unwrap();
        assert_eq!(intervals.len(), 1);
        let interval = intervals[0];
        assert_eq!(interval.start_utc, window.start() - i64::from(offset));
        assert_eq!(interval.end_utc, window.end() - i64::from(offset));
        assert_eq!(interval.offset_seconds, offset);
        assert_eq!(interval.end_utc - interval.start_utc, 3600);
        assert_eq!(
            calendar
                .resolve_local(window.start(), &mut |_| Ok(()))
                .unwrap(),
            vec![interval.start_utc]
        );
        assert_eq!(
            calendar
                .resolve_local(window.end() - 1, &mut |_| Ok(()))
                .unwrap(),
            vec![interval.end_utc - 1]
        );
        assert_eq!(
            calendar
                .resolve_local(window.end(), &mut |_| Ok(()))
                .unwrap(),
            vec![interval.end_utc]
        );
    }
}

#[test]
fn window_horizon_edges_callbacks_and_storage_limits_refuse_without_partial_output() {
    let calendar = calendar(&[-7200, 0, 7200], &[0], &[0, 0, 0]);
    let exact = LocalWindow::containing(LocalGrain::Hour, 3600, 3).unwrap();
    assert_eq!((exact.start(), exact.end()), (-7200, 7200));
    let mut calls = 0;
    let result = calendar
        .resolve_local_window(exact, limits(), &mut |_| {
            calls += 1;
            Ok(())
        })
        .unwrap();
    assert_eq!(result.len(), 2);
    for anchor in [-7201, 7200] {
        let outside = LocalWindow::containing(LocalGrain::Hour, anchor, 0).unwrap();
        assert_eq!(
            calendar.resolve_local_window(outside, limits(), &mut |_| Ok(())),
            Err(Error("CALENDAR_HORIZON_UNPROVEN"))
        );
    }
    for denied in 0..calls {
        let mut visit = 0;
        assert_eq!(
            calendar.resolve_local_window(exact, limits(), &mut |_| {
                let refuse = visit == denied;
                visit += 1;
                if refuse {
                    Err(Error("RESOURCE_LIMIT"))
                } else {
                    Ok(())
                }
            }),
            Err(Error("RESOURCE_LIMIT"))
        );
    }
    for short in [
        Limits {
            nodes: 7,
            ..limits()
        },
        Limits {
            bytes: std::mem::size_of_val(&result[0]) * 2 - 1,
            ..limits()
        },
    ] {
        assert_eq!(
            calendar.resolve_local_window(exact, short, &mut |_| Ok(())),
            Err(Error("RESOURCE_LIMIT"))
        );
    }
    assert_eq!(
        calendar
            .resolve_local_window(exact, limits(), &mut |_| Ok(()))
            .unwrap(),
        result
    );
}
