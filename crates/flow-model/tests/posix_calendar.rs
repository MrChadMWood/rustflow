use flow_model::{
    Error, Limits,
    calendar::{OffsetInterval, PinnedCalendar, posix::PosixTimeZone},
};
use serde_json::Value;

fn limits() -> Limits {
    Limits {
        bytes: 65536,
        nodes: 100000,
        depth: 32,
        integer_digits: 64,
    }
}

#[test]
fn finite_posix_rules_match_libc_with_zoneinfo_disagreements_retained() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/partitions/posix-calendar-libc-v2.json"
    ))
    .unwrap();
    for case in fixture["cases"].as_array().unwrap() {
        let rule =
            PosixTimeZone::parse(case["rule"].as_str().unwrap(), b'3', limits(), &mut |_| {
                Ok(())
            })
            .unwrap();
        let expected: Vec<OffsetInterval> = case["intervals"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| OffsetInterval {
                start_utc: row["start_utc"].as_i64().unwrap(),
                end_utc: row["end_utc"].as_i64().unwrap(),
                offset_seconds: row["offset_seconds"].as_i64().unwrap() as i32,
            })
            .collect();
        assert_eq!(
            rule.compile(
                case["start_utc"].as_i64().unwrap(),
                case["end_utc"].as_i64().unwrap(),
                limits(),
                &mut |_| Ok(())
            )
            .unwrap(),
            expected,
            "{}",
            case["rule"]
        );
        // Every exact boundary and its neighbors also work as a fresh finite
        // horizon, not just a full-year state initialized in northern winter.
        for interval in &expected {
            let lower = interval.start_utc;
            assert_eq!(
                rule.compile(lower, lower + 1, limits(), &mut |_| Ok(()))
                    .unwrap(),
                vec![OffsetInterval {
                    start_utc: lower,
                    end_utc: lower + 1,
                    offset_seconds: interval.offset_seconds
                }]
            );
            assert_eq!(
                rule.compile(
                    interval.end_utc - 1,
                    interval.end_utc,
                    limits(),
                    &mut |_| Ok(())
                )
                .unwrap(),
                vec![OffsetInterval {
                    start_utc: interval.end_utc - 1,
                    end_utc: interval.end_utc,
                    offset_seconds: interval.offset_seconds
                }]
            );
        }
        // Native TZif admission deliberately stays closed pending semantic
        // identity, compatibility and store/execution integration work.
        let hex = case["tzif_hex"].as_str().unwrap();
        let raw: Vec<u8> = hex
            .as_bytes()
            .as_chunks::<2>()
            .0
            .iter()
            .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
            .collect();
        assert!(matches!(
            PinnedCalendar::from_tzif(&raw, 0, 86400, limits(), &mut |_| Ok(())),
            Err(Error("UNSUPPORTED_CALENDAR_FUTURE_RULES"))
        ));
    }
}

#[test]
fn ordinal_zero_and_julian_leap_boundaries_follow_the_explicit_posix_definition() {
    // 2000-01-01 UTC, leap-day midnight and March 1 midnight respectively.
    let january = 946684800;
    let february_28 = january + 58 * 86400;
    let february_29 = january + 59 * 86400;
    let march_1 = january + 60 * 86400;
    for (text, expected) in [
        ("AAA0BBB-1,J59/0,J300/0", february_28),
        ("AAA0BBB-1,J60/0,J300/0", march_1),
        ("AAA0BBB-1,59/0,300/0", february_29),
        ("AAA0BBB-1,60/0,300/0", march_1),
        ("AAA0BBB-1,0/0,300/0", january),
    ] {
        let rule = PosixTimeZone::parse(text, b'3', limits(), &mut |_| Ok(())).unwrap();
        let intervals = rule
            .compile(expected - 1, expected + 1, limits(), &mut |_| Ok(()))
            .unwrap();
        assert_eq!(
            intervals,
            vec![
                OffsetInterval {
                    start_utc: expected - 1,
                    end_utc: expected,
                    offset_seconds: 0
                },
                OffsetInterval {
                    start_utc: expected,
                    end_utc: expected + 1,
                    offset_seconds: 3600
                },
            ],
            "{text}"
        );
    }
}

#[test]
fn complete_parse_and_compile_share_one_budget_and_preserve_callback_errors() {
    let run = |charge: &mut dyn FnMut(usize) -> Result<(), Error>| {
        let rule =
            PosixTimeZone::parse("EST5EDT,M3.2.0,M11.1.0", b'3', limits(), &mut |n| charge(n))?;
        rule.compile(0, 1893456000, limits(), &mut |n| charge(n))
    };
    let (mut work, mut calls) = (0usize, 0usize);
    let expected = run(&mut |n| {
        work += n;
        calls += 1;
        Ok(())
    })
    .unwrap();
    for budget in [work, work - 1, 0, work] {
        let mut left = budget;
        let result = run(&mut |n| {
            left = left.checked_sub(n).ok_or(Error("RESOURCE_LIMIT"))?;
            Ok(())
        });
        if budget == work {
            assert_eq!(result.unwrap(), expected);
        } else {
            assert_eq!(result.unwrap_err(), Error("RESOURCE_LIMIT"));
        }
    }
    for failure in 0..calls {
        let mut current = 0usize;
        assert_eq!(
            run(&mut |_| {
                let index = current;
                current += 1;
                if index == failure {
                    Err(Error("POSIX_CALLBACK_STOP"))
                } else {
                    Ok(())
                }
            })
            .unwrap_err(),
            Error("POSIX_CALLBACK_STOP")
        );
    }
}

#[test]
fn input_bytes_event_storage_and_output_nodes_have_exact_independent_bounds() {
    let text = "EST5EDT,M3.2.0,M11.1.0";
    for bytes in [text.len(), text.len() - 1, 0, text.len()] {
        let mut limits = limits();
        limits.bytes = bytes;
        assert_eq!(
            PosixTimeZone::parse(text, b'3', limits, &mut |_| Ok(())).is_ok(),
            bytes == text.len()
        );
    }
    let rule = PosixTimeZone::parse(text, b'3', limits(), &mut |_| Ok(())).unwrap();
    let mut digits = limits();
    digits.integer_digits = 1;
    assert_eq!(
        PosixTimeZone::parse(text, b'3', digits, &mut |_| Ok(())).unwrap_err(),
        Error("RESOURCE_LIMIT")
    );
    // Three years' two-event expansion, and three returned UTC intervals.
    let bytes = 6 * std::mem::size_of::<(i128, i32)>();
    for (nodes, bytes, accepted) in [
        (12, bytes, true),
        (11, bytes, false),
        (12, bytes - 1, false),
        (12, bytes, true),
    ] {
        let mut limits = limits();
        limits.nodes = nodes;
        limits.bytes = bytes;
        let result = rule.compile(0, 31536000, limits, &mut |_| Ok(()));
        if accepted {
            assert_eq!(result.unwrap().len(), 3);
        } else {
            assert_eq!(result.unwrap_err(), Error("RESOURCE_LIMIT"));
        }
    }
}

#[test]
fn malformed_rules_versions_and_unbounded_horizons_refuse() {
    for text in [
        "",
        "UTC",
        "UT0",
        "<ab>0",
        "<A_B>0",
        "UTC25",
        "UTC000",
        "UTC0junk",
        "UTC0\n",
        "UTC0\0",
        "UTC0DST",
        "UTC0DST,M0.1.0,M11.1.0",
        "UTC0DST,M3.0.0,M11.1.0",
        "UTC0DST,M3.1.7,M11.1.0",
        "UTC0DST,J0,J365",
        "UTC0DST,J366,J300",
        "UTC0DST,366,300",
        "UTC0DST,M3.1.0/168,M11.1.0",
        "UTC0DST,M3.1.0/2:60,M11.1.0",
        "UTC0DST,M3.1.0/2:30:60,M11.1.0",
        "UTC0DST,M3.1.0/2u,M11.1.0",
        "UTC0DST,M3.1.0,M11.1.0,extra",
    ] {
        assert!(
            PosixTimeZone::parse(text, b'3', limits(), &mut |_| Ok(())).is_err(),
            "{text}"
        );
    }
    assert!(
        PosixTimeZone::parse("UTC0DST,M3.1.0/-1,M11.1.0", b'2', limits(), &mut |_| Ok(())).is_err()
    );
    assert!(
        PosixTimeZone::parse("UTC0DST,M3.1.0/25,M11.1.0", b'2', limits(), &mut |_| Ok(())).is_err()
    );
    assert!(PosixTimeZone::parse("UTC0", 0, limits(), &mut |_| Ok(())).is_err());
    let rule =
        PosixTimeZone::parse("UTC0DST,M3.1.0,M11.1.0", b'3', limits(), &mut |_| Ok(())).unwrap();
    assert_eq!(
        rule.compile(i64::MIN, i64::MAX, limits(), &mut |_| Ok(()))
            .unwrap_err(),
        Error("RESOURCE_LIMIT")
    );
    for bound in [i64::MIN, -1, 0, i64::MAX - 1] {
        let intervals = rule
            .compile(bound, bound + 1, limits(), &mut |_| Ok(()))
            .unwrap();
        assert_eq!(intervals.len(), 1);
        assert_eq!(intervals[0].start_utc, bound);
        assert_eq!(intervals[0].end_utc, bound + 1);
    }
    assert_eq!(
        rule.compile(0, 0, limits(), &mut |_| Ok(())).unwrap_err(),
        Error("INVALID_CALENDAR_HORIZON")
    );
    let same = PosixTimeZone::parse("UTC0DST,1/0,1/1", b'3', limits(), &mut |_| Ok(())).unwrap();
    assert_eq!(
        same.compile(0, 31536000, limits(), &mut |_| Ok(()))
            .unwrap_err(),
        Error("INVALID_POSIX_TIME_ZONE")
    );
    let mut short = limits();
    short.nodes = 1;
    assert_eq!(
        rule.compile(0, 31536000, short, &mut |_| Ok(()))
            .unwrap_err(),
        Error("RESOURCE_LIMIT")
    );
    let mut short = limits();
    short.bytes = 1;
    assert_eq!(
        PosixTimeZone::parse("UTC0", b'3', short, &mut |_| Ok(())).unwrap_err(),
        Error("RESOURCE_LIMIT")
    );
}
