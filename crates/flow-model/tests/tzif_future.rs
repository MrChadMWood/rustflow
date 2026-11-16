use flow_model::{
    Error, Limits,
    calendar::{OffsetInterval, PinnedCalendar},
    identity,
    partition::window::{LocalGrain, LocalWindow},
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

fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../../tests/fixtures/partitions/posix-calendar-libc-v2.json"
    ))
    .unwrap()
}

fn intervals(case: &Value) -> Vec<OffsetInterval> {
    case["intervals"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| OffsetInterval {
            start_utc: row["start_utc"].as_i64().unwrap(),
            end_utc: row["end_utc"].as_i64().unwrap(),
            offset_seconds: row["offset_seconds"].as_i64().unwrap() as i32,
        })
        .collect()
}

fn bytes(case: &Value) -> Vec<u8> {
    case["tzif_hex"]
        .as_str()
        .unwrap()
        .as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
        .collect()
}

fn header(transitions: usize, types: usize, chars: usize) -> Vec<u8> {
    let mut output = b"TZif3".to_vec();
    output.extend_from_slice(&[0; 15]);
    for count in [0, 0, 0, transitions as u32, types as u32, chars as u32] {
        output.extend_from_slice(&count.to_be_bytes());
    }
    output
}

// An intentionally minimal 32-bit compatibility block; the authoritative
// 64-bit block retains the independently supplied transition instants/offsets.
fn tzif(times: &[i64], kinds: &[u8], standard: i32, daylight: i32, footer: &str) -> Vec<u8> {
    let mut output = header(0, 1, 4);
    output.extend_from_slice(&0i32.to_be_bytes());
    output.extend_from_slice(&[0, 0]);
    output.extend_from_slice(b"UTC\0");
    output.extend_from_slice(&header(times.len(), 2, 8));
    for time in times {
        output.extend_from_slice(&time.to_be_bytes());
    }
    output.extend_from_slice(kinds);
    for (offset, dst, name) in [(standard, 0, 0), (daylight, 1, 4)] {
        output.extend_from_slice(&offset.to_be_bytes());
        output.extend_from_slice(&[dst, name]);
    }
    output.extend_from_slice(b"AAA\0BBB\0");
    output.push(b'\n');
    output.extend_from_slice(footer.as_bytes());
    output.push(b'\n');
    output
}

#[test]
fn opted_in_footer_calendars_match_all_independent_rules_and_bind_a_distinct_identity() {
    for case in fixture()["cases"].as_array().unwrap() {
        let raw = bytes(case);
        let (start, end) = (
            case["start_utc"].as_i64().unwrap(),
            case["end_utc"].as_i64().unwrap(),
        );
        let calendar = PinnedCalendar::from_tzif_with_future_rules(
            &raw,
            start,
            end,
            limits(),
            &mut |_| Ok(()),
        )
        .unwrap();
        assert_eq!(calendar.intervals(), intervals(case), "{}", case["rule"]);
        let source_digest = identity::blob_digest(&raw);
        assert_eq!(calendar.source_digest(), source_digest);
        let descriptor = json!({"kind":"PINNED_TZIF_CALENDAR_V2","source_digest":source_digest,
            "start_utc":start.to_string(),"end_utc":end.to_string(),
            "future_rules":"POSIX_TZIF_V2_V3_FINITE","leap_seconds":"REFUSED"});
        assert_eq!(
            calendar.contract_id(),
            identity::content_id("contract", &descriptor, limits()).unwrap()
        );
        if case["rule"] == "<+03>-3" {
            assert_eq!(
                calendar
                    .resolve_local(start + 10800, &mut |_| Ok(()))
                    .unwrap(),
                vec![start]
            );
            assert_eq!(
                calendar
                    .resolve_local(end + 10800 - 1, &mut |_| Ok(()))
                    .unwrap(),
                vec![end - 1]
            );
        }
        if case["rule"] == "EST5EDT,M3.2.0,M11.1.0" {
            let mut version_two = raw.clone();
            version_two[4] = b'2';
            assert_eq!(&version_two[54..58], b"TZif");
            version_two[58] = b'2';
            let second = PinnedCalendar::from_tzif_with_future_rules(
                &version_two,
                start,
                end,
                limits(),
                &mut |_| Ok(()),
            )
            .unwrap();
            assert_eq!(second.intervals(), calendar.intervals());
            assert_ne!(second.source_digest(), calendar.source_digest());
            assert_ne!(second.contract_id(), calendar.contract_id());
        }
        assert_eq!(
            PinnedCalendar::from_tzif(&raw, start, end, limits(), &mut |_| Ok(())).unwrap_err(),
            Error("UNSUPPORTED_CALENDAR_FUTURE_RULES")
        );
    }
}

#[test]
fn empty_footer_keeps_legacy_identity_intervals_and_exact_charge_stream() {
    let raw = tzif(&[0, 86400, 172800], &[0, 1, 0], 0, 3600, "");
    let (mut old_work, mut new_work) = (Vec::new(), Vec::new());
    let old = PinnedCalendar::from_tzif(&raw, 0, 172800, limits(), &mut |n| {
        old_work.push(n);
        Ok(())
    })
    .unwrap();
    let new = PinnedCalendar::from_tzif_with_future_rules(&raw, 0, 172800, limits(), &mut |n| {
        new_work.push(n);
        Ok(())
    })
    .unwrap();
    assert_eq!(new.contract_id(), old.contract_id());
    assert_eq!(new.source_digest(), old.source_digest());
    assert_eq!(new.intervals(), old.intervals());
    assert_eq!(new_work, old_work);
    assert_eq!(
        PinnedCalendar::from_tzif_with_future_rules(&raw, 0, 172801, limits(), &mut |_| Ok(()))
            .unwrap_err(),
        Error("CALENDAR_HORIZON_UNPROVEN")
    );
}

fn northern() -> (Value, Vec<OffsetInterval>, Vec<i64>) {
    let case = fixture()["cases"][2].clone();
    assert_eq!(case["rule"], "EST5EDT,M3.2.0,M11.1.0");
    let expected = intervals(&case);
    let times = vec![
        expected[0].start_utc,
        expected[0].end_utc,
        expected[1].end_utc,
    ];
    (case, expected, times)
}

#[test]
fn explicit_prefix_and_footer_splice_without_rewriting_history_or_accepting_a_false_boundary() {
    let (case, expected, times) = northern();
    let raw = tzif(
        &times,
        &[0, 1, 0],
        -18000,
        -14400,
        case["rule"].as_str().unwrap(),
    );
    let end = case["end_utc"].as_i64().unwrap();
    let calendar =
        PinnedCalendar::from_tzif_with_future_rules(&raw, times[0], end, limits(), &mut |_| Ok(()))
            .unwrap();
    assert_eq!(calendar.intervals(), expected);
    assert_eq!(
        PinnedCalendar::from_tzif_with_future_rules(
            &raw,
            times[0] - 1,
            end,
            limits(),
            &mut |_| Ok(())
        )
        .unwrap_err(),
        Error("CALENDAR_HORIZON_UNPROVEN")
    );
    let false_boundary = tzif(
        &times,
        &[0, 1, 1],
        -18000,
        -14400,
        case["rule"].as_str().unwrap(),
    );
    assert_eq!(
        PinnedCalendar::from_tzif_with_future_rules(
            &false_boundary,
            times[0],
            end,
            limits(),
            &mut |_| Ok(())
        )
        .unwrap_err(),
        Error("TZIF_FOOTER_BOUNDARY_MISMATCH")
    );
    let mut corrected = times.clone();
    corrected[1] += 600;
    let changed = tzif(
        &corrected,
        &[0, 1, 0],
        -18000,
        -14400,
        case["rule"].as_str().unwrap(),
    );
    let changed =
        PinnedCalendar::from_tzif_with_future_rules(&changed, times[0], end, limits(), &mut |_| {
            Ok(())
        })
        .unwrap();
    let mut changed_expected = expected;
    changed_expected[0].end_utc += 600;
    changed_expected[1].start_utc += 600;
    assert_eq!(changed.intervals(), changed_expected);
    assert_ne!(changed.contract_id(), calendar.contract_id());
    // A horizon entirely beyond the last explicit transition still derives its
    // current seasonal state, rather than carrying the last standard type forever.
    let summer = changed_expected[3].start_utc + 86400;
    let future = PinnedCalendar::from_tzif_with_future_rules(
        &raw,
        summer,
        summer + 1,
        limits(),
        &mut |_| Ok(()),
    )
    .unwrap();
    assert_eq!(future.intervals()[0].offset_seconds, -14400);
}

#[test]
fn malformed_tzif_and_late_footer_fail_without_mutating_input_or_masking_corruption() {
    let valid = tzif(&[0, 100, 200], &[0, 1, 0], 0, 3600, "UTC0");
    let mut missing_newline = valid.clone();
    missing_newline.pop();
    let mut leap = valid.clone();
    leap[28..32].copy_from_slice(&1u32.to_be_bytes());
    let body = 44 + 10 + 44; // two headers and the minimal compatibility block
    let indexes = body + 3 * 8;
    let types = indexes + 3;
    let chars = types + 2 * 6;
    let mut bad_type = valid.clone();
    bad_type[types + 4] = 2;
    let mut bad_index = valid.clone();
    bad_index[indexes + 2] = 2;
    let mut unspecified = valid.clone();
    unspecified[chars..chars + 4].copy_from_slice(b"-00\0");
    for (raw, error) in [
        (missing_newline, Error("INVALID_TZIF")),
        (leap, Error("UNSUPPORTED_CALENDAR_LEAP_SECONDS")),
        (bad_type, Error("INVALID_TZIF")),
        (bad_index, Error("INVALID_TZIF")),
        (unspecified, Error("TZIF_FOOTER_BOUNDARY_MISMATCH")),
        (
            tzif(&[0, 200, 100], &[0, 1, 0], 0, 3600, "UTC0"),
            Error("INVALID_TZIF"),
        ),
        (
            tzif(&[0, 100, 100], &[0, 1, 0], 0, 3600, "UTC0"),
            Error("INVALID_TZIF"),
        ),
        (
            tzif(&[0, 100, 200], &[0, 1, 0], 0, 3600, "UTC0\n"),
            Error("INVALID_TZIF"),
        ),
        (
            tzif(&[0, 100, 200], &[0, 1, 0], 0, 3600, "UTC0é"),
            Error("INVALID_TZIF"),
        ),
        (
            tzif(&[0, 100, 200], &[0, 1, 0], 0, 3600, "UTC0DST"),
            Error("INVALID_POSIX_TIME_ZONE"),
        ),
    ] {
        let before = raw.clone();
        assert_eq!(
            PinnedCalendar::from_tzif_with_future_rules(&raw, 0, 86400, limits(), &mut |_| Ok(()))
                .unwrap_err(),
            error
        );
        assert_eq!(raw, before);
        assert!(
            PinnedCalendar::from_tzif_with_future_rules(
                &valid,
                0,
                86400,
                limits(),
                &mut |_| Ok(())
            )
            .is_ok()
        );
    }
}

#[test]
fn composed_compile_points_and_day_windows_have_one_work_and_storage_allowance() {
    let (case, expected, times) = northern();
    let raw = tzif(
        &times,
        &[0, 1, 0],
        -18000,
        -14400,
        case["rule"].as_str().unwrap(),
    );
    let end = case["end_utc"].as_i64().unwrap();
    let (spring, fall) = (expected[2].end_utc, expected[3].end_utc);
    let gap = spring - 18000 + 1800;
    let fold = fall - 18000 + 1800;
    let run = |charge: &mut dyn FnMut(usize) -> Result<(), Error>| -> Result<(), Error> {
        let calendar =
            PinnedCalendar::from_tzif_with_future_rules(&raw, times[0], end, limits(), &mut |n| {
                charge(n)
            })?;
        assert!(calendar.resolve_local(gap, &mut |n| charge(n))?.is_empty());
        assert_eq!(
            calendar.resolve_local(fold, &mut |n| charge(n))?,
            vec![fold + 14400, fold + 18000]
        );
        for (local, hours) in [(gap, 23), (fold, 25)] {
            let window = LocalWindow::containing(LocalGrain::Day, local, 0)?;
            let utc = calendar.resolve_local_window(window, limits(), &mut |n| charge(n))?;
            assert_eq!(
                utc.iter()
                    .map(|part| part.end_utc - part.start_utc)
                    .sum::<i64>(),
                hours * 3600
            );
        }
        Ok(())
    };
    let (mut work, mut calls) = (0usize, 0usize);
    run(&mut |n| {
        work += n;
        calls += 1;
        Ok(())
    })
    .unwrap();
    for allowed in [work, work - 1, 0, work] {
        let mut left = allowed;
        assert_eq!(
            run(&mut |n| {
                left = left.checked_sub(n).ok_or(Error("RESOURCE_LIMIT"))?;
                Ok(())
            })
            .is_ok(),
            allowed == work
        );
    }
    for stop in 0..calls {
        let mut current = 0;
        assert_eq!(
            run(&mut |_| {
                let index = current;
                current += 1;
                if index == stop {
                    Err(Error("FUTURE_CALLBACK_STOP"))
                } else {
                    Ok(())
                }
            }),
            Err(Error("FUTURE_CALLBACK_STOP"))
        );
    }
    for (nodes, bytes, accepted) in [
        (52, 512, true),
        (51, 512, false),
        (52, 511, false),
        (52, 512, true),
    ] {
        let mut reader = limits();
        reader.nodes = nodes;
        reader.bytes = bytes;
        let result =
            PinnedCalendar::from_tzif_with_future_rules(&raw, times[0], end, reader, &mut |_| {
                Ok(())
            });
        if accepted {
            assert_eq!(result.unwrap().intervals(), expected);
        } else {
            assert_eq!(result.unwrap_err(), Error("RESOURCE_LIMIT"));
        }
    }
    eprintln!(
        "portable_future_calendar_complete_work={work} exact_one_short_zero_fresh=true points_and_both_day_windows=true native_admission=false"
    );
}
