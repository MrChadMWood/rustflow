//! Time domains (PT-02): every grain across DST gaps and folds, the
//! half-hour shift, 23/24/25-hour days, keys in chronological byte order,
//! and the horizon refusal. Expected instants come from Python `zoneinfo`
//! and the retained fixtures, not from this code.

use flow_core::{
    slices::{Code, Grain, TimeDomain, TimeSpec, WeekStart, Window},
    tick::{Offsets, parse_rfc3339},
};
use flow_model::{Limits, calendar::PinnedCalendar};

fn at(text: &str) -> i64 {
    parse_rfc3339(text).unwrap_or_else(|| panic!("bad instant {text}"))
}

fn limits() -> Limits {
    Limits {
        bytes: 65536,
        nodes: 100000,
        depth: 32,
        integer_digits: 64,
    }
}

const H: i64 = 3600;

/// America/New_York 2024: EDT from 2024-03-10T07:00Z to 2024-11-03T06:00Z.
fn new_york() -> Offsets {
    Offsets::table(vec![
        (
            at("2023-12-01T00:00:00Z"),
            at("2024-03-10T07:00:00Z"),
            -18000,
        ),
        (
            at("2024-03-10T07:00:00Z"),
            at("2024-11-03T06:00:00Z"),
            -14400,
        ),
        (
            at("2024-11-03T06:00:00Z"),
            at("2025-02-01T00:00:00Z"),
            -18000,
        ),
    ])
    .unwrap()
}

/// Australia/Lord_Howe 2024: +11 until 2024-04-06T15:00Z, +10:30 until
/// 2024-10-05T15:30Z, then +11 (a half-hour shift).
fn lord_howe() -> Offsets {
    Offsets::table(vec![
        (
            at("2024-01-01T00:00:00Z"),
            at("2024-04-06T15:00:00Z"),
            39600,
        ),
        (
            at("2024-04-06T15:00:00Z"),
            at("2024-10-05T15:30:00Z"),
            37800,
        ),
        (
            at("2024-10-05T15:30:00Z"),
            at("2025-01-01T00:00:00Z"),
            39600,
        ),
    ])
    .unwrap()
}

/// Pacific/Apia skipped 2011-12-30: -10 until 2011-12-30T10:00Z, then +14.
fn apia() -> Offsets {
    Offsets::table(vec![
        (
            at("2011-12-01T00:00:00Z"),
            at("2011-12-30T10:00:00Z"),
            -36000,
        ),
        (
            at("2011-12-30T10:00:00Z"),
            at("2012-02-01T00:00:00Z"),
            50400,
        ),
    ])
    .unwrap()
}

fn domain(grain: Grain, zone: &str, offsets: Offsets) -> TimeDomain {
    let mut spec = TimeSpec::new(grain, zone);
    if grain == Grain::Week {
        spec.week_start = Some(WeekStart::Sunday);
    }
    TimeDomain::new(spec, offsets).unwrap()
}

fn hours(window: Window) -> f64 {
    (window.end_s - window.start_s) as f64 / H as f64
}

/// The partitions from `first` while their start is before `until`.
fn walk(domain: &TimeDomain, first: &str, until: i64) -> Vec<(String, Window)> {
    let mut out = vec![(first.to_owned(), domain.window(first).unwrap())];
    loop {
        let next = domain.next(&out.last().unwrap().0).unwrap();
        if next.1.start_s >= until {
            return out;
        }
        out.push(next);
    }
}

fn assert_tiles(parts: &[(String, Window)]) {
    for pair in parts.windows(2) {
        assert_eq!(pair[0].1.end_s, pair[1].1.start_s, "{pair:?}");
        assert!(pair[0].0 < pair[1].0, "byte order is time order: {pair:?}");
    }
}

#[test]
fn days_are_23_24_and_25_hours_across_new_york_changes() {
    let day = domain(Grain::Day, "America/New_York", new_york());
    for (key, start, length) in [
        ("2024-03-09", "2024-03-09T05:00:00Z", 24.0),
        ("2024-03-10", "2024-03-10T05:00:00Z", 23.0),
        ("2024-03-11", "2024-03-11T04:00:00Z", 24.0),
        ("2024-11-02", "2024-11-02T04:00:00Z", 24.0),
        ("2024-11-03", "2024-11-03T04:00:00Z", 25.0),
        ("2024-11-04", "2024-11-04T05:00:00Z", 24.0),
    ] {
        let window = day.window(key).unwrap();
        assert_eq!(window.start_s, at(start), "{key}");
        assert_eq!(hours(window), length, "{key}");
        assert_eq!(day.containing(window.start_s).unwrap().0, key);
        assert_eq!(day.containing(window.end_s - 1).unwrap().0, key);
    }
    let days = walk(&day, "2024-01-01", at("2025-01-01T05:00:00Z"));
    assert_eq!(days.len(), 366);
    assert_tiles(&days);
    assert_eq!(day.previous("2024-03-11").unwrap().0, "2024-03-10");
}

#[test]
fn hours_split_a_fold_and_skip_a_gap_with_utc_keys() {
    let hour = domain(Grain::Hour, "America/New_York", new_york());
    // Fold: civil 01:00 occurs twice, as two partitions with distinct keys.
    let nov = walk(&hour, "2024-11-03T04:00Z", at("2024-11-04T05:00:00Z"));
    assert_eq!(nov.len(), 25);
    assert_tiles(&nov);
    let keys: Vec<&str> = nov[..4].iter().map(|(key, _)| key.as_str()).collect();
    assert_eq!(
        keys,
        [
            "2024-11-03T04:00Z",
            "2024-11-03T05:00Z",
            "2024-11-03T06:00Z",
            "2024-11-03T07:00Z"
        ]
    );
    assert!(nov.iter().all(|(_, window)| hours(*window) == 1.0));
    // Gap: civil 02:00 is skipped; 01:00 EST is followed by 03:00 EDT.
    let mar = walk(&hour, "2024-03-10T05:00Z", at("2024-03-11T04:00:00Z"));
    assert_eq!(mar.len(), 23);
    assert_tiles(&mar);
    assert_eq!(mar[1].0, "2024-03-10T06:00Z");
    assert_eq!(mar[2].0, "2024-03-10T07:00Z");
    // The day's window holds exactly its hours.
    let day = domain(Grain::Day, "America/New_York", new_york());
    assert_eq!(day.window("2024-11-03").unwrap().end_s, nov[24].1.end_s);
    // A key that is not an hour start is refused.
    let error = hour.window("2024-11-03T05:30Z").unwrap_err();
    assert_eq!(error.code(), Some(Code::KeyInvalid));
}

#[test]
fn a_half_hour_shift_gives_one_short_hour_and_half_hour_days() {
    let hour = domain(Grain::Hour, "Australia/Lord_Howe", lord_howe());
    // DST ends: 02:00 +11 becomes 01:30 +10:30.
    let april = walk(&hour, "2024-04-06T13:00Z", at("2024-04-06T17:00:00Z"));
    let got: Vec<(&str, f64)> = april
        .iter()
        .map(|(key, window)| (key.as_str(), hours(*window)))
        .collect();
    assert_eq!(
        got,
        [
            ("2024-04-06T13:00Z", 1.0),
            ("2024-04-06T14:00Z", 1.0),
            ("2024-04-06T15:00Z", 0.5),
            ("2024-04-06T15:30Z", 1.0),
            ("2024-04-06T16:30Z", 1.0),
        ]
    );
    // DST starts: 02:00 +10:30 becomes 02:30 +11.
    let october = walk(&hour, "2024-10-05T14:30Z", at("2024-10-05T17:00:00Z"));
    let got: Vec<(&str, f64)> = october
        .iter()
        .map(|(key, window)| (key.as_str(), hours(*window)))
        .collect();
    assert_eq!(
        got,
        [
            ("2024-10-05T14:30Z", 1.0),
            ("2024-10-05T15:30Z", 0.5),
            ("2024-10-05T16:00Z", 1.0),
        ]
    );
    let day = domain(Grain::Day, "Australia/Lord_Howe", lord_howe());
    let april_7 = day.window("2024-04-07").unwrap();
    assert_eq!(april_7.start_s, at("2024-04-06T13:00:00Z"));
    assert_eq!(hours(april_7), 24.5);
    assert_eq!(walk(&hour, "2024-04-06T13:00Z", april_7.end_s).len(), 25);
    let october_6 = day.window("2024-10-06").unwrap();
    assert_eq!(october_6.start_s, at("2024-10-05T13:30:00Z"));
    assert_eq!(hours(october_6), 23.5);
    assert_eq!(walk(&hour, "2024-10-05T13:30Z", october_6.end_s).len(), 24);
}

#[test]
fn a_hour_offset_starts_hours_past_the_hour() {
    let mut spec = TimeSpec::new(Grain::Hour, "UTC");
    spec.offset_s = 30 * 60;
    let hour = TimeDomain::new(spec, Offsets::Fixed).unwrap();
    let (key, window) = hour.containing(at("2024-11-03T05:10:00Z")).unwrap();
    assert_eq!(key, "2024-11-03T04:30Z");
    assert_eq!(hours(window), 1.0);
    assert_eq!(
        hour.window("2024-11-03T05:00Z").unwrap_err().code(),
        Some(Code::KeyInvalid)
    );
}

#[test]
fn a_day_offset_moves_the_boundary_and_the_extra_hour() {
    let mut spec = TimeSpec::new(Grain::Day, "America/New_York");
    spec.offset_s = 6 * H;
    let day = TimeDomain::new(spec, new_york()).unwrap();
    // 2024-11-02 06:00 EDT to 2024-11-03 06:00 EST holds the fold.
    let window = day.window("2024-11-02").unwrap();
    assert_eq!(window.start_s, at("2024-11-02T10:00:00Z"));
    assert_eq!(hours(window), 25.0);
    assert_eq!(hours(day.window("2024-11-03").unwrap()), 24.0);
    // Civil 03:00 on 2024-11-03 is before the 06:00 boundary.
    assert_eq!(
        day.containing(at("2024-11-03T08:00:00Z")).unwrap().0,
        "2024-11-02"
    );
}

#[test]
fn midnight_gaps_and_folds_resolve_by_the_schedule_rule() {
    // Retained IANA TZif for America/Havana: midnight is skipped on
    // 2001-04-01 and repeated on 2015-11-01.
    let raw = include_bytes!("../../../tests/fixtures/calendar/monthly/America_Havana.tzif");
    let calendar = PinnedCalendar::from_tzif_with_future_rules(
        raw,
        at("2000-01-01T00:00:00Z"),
        at("2017-01-01T00:00:00Z"),
        limits(),
        &mut |_| Ok(()),
    )
    .unwrap();
    let day =
        TimeDomain::from_calendar(TimeSpec::new(Grain::Day, "America/Havana"), &calendar).unwrap();
    for (key, start, length) in [
        ("2001-03-31", "2001-03-31T05:00:00Z", 24.0),
        // Midnight is in the gap: the day starts at the gap's end.
        ("2001-04-01", "2001-04-01T05:00:00Z", 23.0),
        ("2015-10-31", "2015-10-31T04:00:00Z", 24.0),
        // Midnight is in the fold: the day starts at its first occurrence.
        ("2015-11-01", "2015-11-01T04:00:00Z", 25.0),
        ("2015-11-02", "2015-11-02T05:00:00Z", 24.0),
    ] {
        let window = day.window(key).unwrap();
        assert_eq!(window.start_s, at(start), "{key}");
        assert_eq!(hours(window), length, "{key}");
    }
    let month = TimeDomain::from_calendar(TimeSpec::new(Grain::Month, "America/Havana"), &calendar)
        .unwrap();
    let april = month.window("2001-04").unwrap();
    assert_eq!(april.start_s, at("2001-04-01T05:00:00Z"));
    assert_eq!(april.end_s, at("2001-05-01T04:00:00Z"));
    let november = month.window("2015-11").unwrap();
    assert_eq!(november.start_s, at("2015-11-01T04:00:00Z"));
}

#[test]
fn a_skipped_civil_day_has_no_partition() {
    let day = domain(Grain::Day, "Pacific/Apia", apia());
    assert_eq!(
        day.window("2011-12-29").unwrap(),
        Window {
            start_s: at("2011-12-29T10:00:00Z"),
            end_s: at("2011-12-30T10:00:00Z")
        }
    );
    assert_eq!(
        day.window("2011-12-30").unwrap_err().code(),
        Some(Code::KeyInvalid)
    );
    assert_eq!(day.next("2011-12-29").unwrap().0, "2011-12-31");
    assert_eq!(day.previous("2011-12-31").unwrap().0, "2011-12-29");
    assert_eq!(day.shift("2011-12-28", 2).unwrap().0, "2011-12-31");
    assert_eq!(
        day.containing(at("2011-12-30T10:00:00Z")).unwrap().0,
        "2011-12-31"
    );
    let days = walk(&day, "2011-12-25", at("2012-01-05T00:00:00Z"));
    assert_tiles(&days);
    assert!(!days.iter().any(|(key, _)| key == "2011-12-30"));
    // An hourly domain has no gap at all on the UTC axis.
    let hour = domain(Grain::Hour, "Pacific/Apia", apia());
    assert_eq!(
        hour.next("2011-12-30T09:00Z").unwrap().0,
        "2011-12-30T10:00Z"
    );
}

#[test]
fn weeks_need_a_start_day_and_key_by_their_civil_start() {
    let sunday = domain(Grain::Week, "America/New_York", new_york());
    let window = sunday.window("2024-11-03").unwrap();
    assert_eq!(window.start_s, at("2024-11-03T04:00:00Z"));
    assert_eq!(hours(window), 7.0 * 24.0 + 1.0);
    assert_eq!(
        sunday.window("2024-11-04").unwrap_err().code(),
        Some(Code::KeyInvalid)
    );
    assert_eq!(sunday.next("2024-11-03").unwrap().0, "2024-11-10");
    assert_eq!(
        sunday.containing(at("2024-03-12T00:00:00Z")).unwrap().0,
        "2024-03-10"
    );
    assert_eq!(
        hours(sunday.window("2024-03-10").unwrap()),
        7.0 * 24.0 - 1.0
    );
    let mut spec = TimeSpec::new(Grain::Week, "America/New_York");
    spec.week_start = Some(WeekStart::Monday);
    let monday = TimeDomain::new(spec, new_york()).unwrap();
    assert_eq!(
        monday.containing(at("2024-11-03T12:00:00Z")).unwrap().0,
        "2024-10-28"
    );
    assert_tiles(&walk(&monday, "2024-01-01", at("2025-01-01T00:00:00Z")));
    // Every week start day.
    for (start, key) in [
        (WeekStart::Monday, "2024-10-28"),
        (WeekStart::Tuesday, "2024-10-29"),
        (WeekStart::Wednesday, "2024-10-30"),
        (WeekStart::Thursday, "2024-10-31"),
        (WeekStart::Friday, "2024-11-01"),
        (WeekStart::Saturday, "2024-11-02"),
        (WeekStart::Sunday, "2024-11-03"),
    ] {
        let mut spec = TimeSpec::new(Grain::Week, "UTC");
        spec.week_start = Some(start);
        let week = TimeDomain::new(spec, Offsets::Fixed).unwrap();
        assert_eq!(
            week.containing(at("2024-11-03T12:00:00Z")).unwrap().0,
            key,
            "{start:?}"
        );
    }
}

#[test]
fn months_follow_the_calendar_and_clamp_the_anchor_day() {
    let month = domain(Grain::Month, "America/New_York", new_york());
    // Retained vectors: 2024-03 is 2024-03-01T05:00Z to 2024-04-01T04:00Z.
    let march = month.window("2024-03").unwrap();
    assert_eq!((march.start_s, march.end_s), (1709269200, 1711944000));
    assert_eq!(march.end_s - march.start_s, 31 * 86400 - 3600);
    assert_eq!(month.next("2024-11").unwrap().0, "2024-12");
    assert_eq!(
        month.next("2024-12").unwrap_err().code(),
        Some(Code::Horizon)
    );
    let mut spec = TimeSpec::new(Grain::Month, "UTC");
    spec.day = Some(31);
    let anchored = TimeDomain::new(spec, Offsets::Fixed).unwrap();
    for (key, start, end) in [
        ("2024-01", "2024-01-31", "2024-02-29"),
        ("2024-02", "2024-02-29", "2024-03-31"),
        ("2023-02", "2023-02-28", "2023-03-31"),
        ("2024-04", "2024-04-30", "2024-05-31"),
    ] {
        let window = anchored.window(key).unwrap();
        assert_eq!(window.start_s, at(&format!("{start}T00:00:00Z")), "{key}");
        assert_eq!(window.end_s, at(&format!("{end}T00:00:00Z")), "{key}");
    }
    assert_eq!(
        anchored.containing(at("2024-03-30T12:00:00Z")).unwrap().0,
        "2024-02"
    );
    assert_eq!(
        anchored.containing(at("2024-03-31T00:00:00Z")).unwrap().0,
        "2024-03"
    );
}

#[test]
fn utc_months_match_the_independent_gregorian_corpus() {
    // Ported from flow-model's monthly_window vectors (Python datetime).
    let corpus: serde_json::Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/calendar/monthly/gregorian-vectors.json"
    ))
    .unwrap();
    let month = TimeDomain::new(TimeSpec::new(Grain::Month, "UTC"), Offsets::Fixed).unwrap();
    let mut checked = 0;
    for vector in corpus["vectors"].as_array().unwrap() {
        if vector["preceding"].as_i64() != Some(0) {
            continue;
        }
        let (key, window) = month
            .containing(vector["anchor"].as_i64().unwrap())
            .unwrap();
        assert_eq!(window.start_s, vector["start"].as_i64().unwrap(), "{key}");
        assert_eq!(window.end_s, vector["end"].as_i64().unwrap(), "{key}");
        assert_eq!(month.window(&key).unwrap(), window);
        checked += 1;
    }
    assert!(checked >= 500, "{checked}");
}

#[test]
fn the_retained_new_york_tzif_agrees_with_the_hand_table() {
    let raw = include_bytes!("../../../tests/fixtures/calendar/monthly/America_New_York.tzif");
    let calendar = PinnedCalendar::from_tzif_with_future_rules(
        raw,
        at("2024-01-01T00:00:00Z"),
        at("2025-01-01T00:00:00Z"),
        limits(),
        &mut |_| Ok(()),
    )
    .unwrap();
    for grain in [Grain::Hour, Grain::Day, Grain::Week, Grain::Month] {
        let mut spec = TimeSpec::new(grain, "America/New_York");
        if grain == Grain::Week {
            spec.week_start = Some(WeekStart::Sunday);
        }
        let pinned = TimeDomain::from_calendar(spec.clone(), &calendar).unwrap();
        let hand = TimeDomain::new(spec, new_york()).unwrap();
        for instant in [
            "2024-03-10T06:59:59Z",
            "2024-03-10T07:00:00Z",
            "2024-06-15T12:00:00Z",
            "2024-11-03T05:59:59Z",
            "2024-11-03T06:00:00Z",
        ] {
            assert_eq!(
                pinned.containing(at(instant)).unwrap(),
                hand.containing(at(instant)).unwrap(),
                "{grain:?} {instant}"
            );
        }
    }
}

#[test]
fn the_horizon_is_refused_never_guessed() {
    let day = domain(Grain::Day, "America/New_York", new_york());
    for key in ["2023-11-30", "2025-01-31", "2025-02-01"] {
        assert_eq!(
            day.window(key).unwrap_err().code(),
            Some(Code::Horizon),
            "{key}"
        );
    }
    assert_eq!(day.window("2025-01-30").map(|_| ()), Ok(()));
    assert_eq!(
        day.next("2025-01-30").unwrap_err().code(),
        Some(Code::Horizon)
    );
    let hour = domain(Grain::Hour, "America/New_York", new_york());
    assert!(hour.window("2025-01-31T23:00Z").is_ok());
    assert_eq!(
        hour.window("2025-02-01T00:00Z").unwrap_err().code(),
        Some(Code::Horizon)
    );
    assert_eq!(
        hour.containing(at("2023-11-30T23:59:59Z"))
            .unwrap_err()
            .code(),
        Some(Code::Horizon)
    );
    let month = domain(Grain::Month, "America/New_York", new_york());
    assert_eq!(
        month.window("2025-01").unwrap_err().code(),
        Some(Code::Horizon)
    );
    // The first partition wholly inside the table.
    assert_eq!(
        day.first_at_or_after(at("2023-12-01T00:00:00Z")).unwrap().0,
        "2023-12-01"
    );
    let hourly_lh = domain(Grain::Hour, "Australia/Lord_Howe", lord_howe());
    // Lord Howe's table starts at 2024-01-01T00:00Z, on an hour boundary.
    assert_eq!(
        hourly_lh
            .first_at_or_after(at("2024-01-01T00:00:00Z"))
            .unwrap()
            .0,
        "2024-01-01T00:00Z"
    );
}

#[test]
fn definitions_are_checked() {
    let refused = |spec: TimeSpec, offsets: Offsets| {
        assert_eq!(
            TimeDomain::new(spec.clone(), offsets).unwrap_err().code,
            Code::DomainInvalid,
            "{spec:?}"
        );
    };
    refused(TimeSpec::new(Grain::Week, "UTC"), Offsets::Fixed);
    let mut spec = TimeSpec::new(Grain::Day, "UTC");
    spec.week_start = Some(WeekStart::Monday);
    refused(spec, Offsets::Fixed);
    for day in [0, 32] {
        let mut spec = TimeSpec::new(Grain::Month, "UTC");
        spec.day = Some(day);
        refused(spec, Offsets::Fixed);
    }
    let mut spec = TimeSpec::new(Grain::Day, "UTC");
    spec.day = Some(1);
    refused(spec, Offsets::Fixed);
    for offset in [-60, 3600, 61] {
        let mut spec = TimeSpec::new(Grain::Hour, "UTC");
        spec.offset_s = offset;
        refused(spec, Offsets::Fixed);
    }
    let mut spec = TimeSpec::new(Grain::Day, "UTC");
    spec.offset_s = 86400;
    refused(spec, Offsets::Fixed);
    refused(
        TimeSpec::new(Grain::Day, "America/New_York"),
        Offsets::Fixed,
    );
    refused(TimeSpec::new(Grain::Day, ""), Offsets::Fixed);
    // Local mean time (-17762 s) has no whole-minute hour keys.
    let lmt = Offsets::table(vec![(0, 86400, -17762)]).unwrap();
    refused(TimeSpec::new(Grain::Hour, "America/New_York"), lmt.clone());
    TimeDomain::new(TimeSpec::new(Grain::Day, "America/New_York"), lmt).unwrap();
    // Adjacent equal offsets merge, so a table split by an abbreviation
    // change gives the same key space.
    let split = Offsets::table(vec![(0, 100 * H, 0), (100 * H, 200 * H, 0)]).unwrap();
    let whole = Offsets::table(vec![(0, 200 * H, 0)]).unwrap();
    let a = TimeDomain::new(TimeSpec::new(Grain::Hour, "Etc/UTC"), split).unwrap();
    let b = TimeDomain::new(TimeSpec::new(Grain::Hour, "Etc/UTC"), whole).unwrap();
    assert!(a.same_key_space(&b));
    assert_eq!(a.window("1970-01-01T99:00Z").ok(), None);
    assert_eq!(a.next("1970-01-04T03:00Z").unwrap().0, "1970-01-04T04:00Z");
}

#[test]
fn spec_documents_round_trip() {
    let mut spec = TimeSpec::new(Grain::Week, "America/New_York");
    spec.week_start = Some(WeekStart::Monday);
    spec.offset_s = 21600;
    let text = serde_json::to_string(&spec).unwrap();
    assert_eq!(
        text,
        r#"{"grain":"week","timezone":"America/New_York","offset_s":21600,"week-start":"monday"}"#
    );
    assert_eq!(serde_json::from_str::<TimeSpec>(&text).unwrap(), spec);
    assert!(serde_json::from_str::<TimeSpec>(r#"{"grain":"day","timezone":"UTC","x":1}"#).is_err());
}
