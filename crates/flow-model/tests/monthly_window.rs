use flow_model::{
    Error, Limits,
    calendar::PinnedCalendar,
    partition::window::{LocalGrain, LocalWindow, TimeWindowQuery},
};
use serde_json::json;

fn limits() -> Limits {
    Limits {
        bytes: 65536,
        nodes: 10000,
        depth: 32,
        integer_digits: 32,
    }
}

#[test]
fn independent_gregorian_month_vectors_and_checked_edges() {
    // POSIX civil seconds from published Gregorian dates, independent of the
    // implementation under test. Includes exact starts, preceding months and BCE.
    for (anchor, preceding, start, end) in [
        (1707955200, 0, 1706745600, 1709251200), // leap February 2024
        (1676419200, 0, 1675209600, 1677628800), // February 2023
        (1704067200, 1, 1701388800, 1706745600), // December -> January
        (1714521600, 1, 1711929600, 1717200000), // April -> May
        (1709251200, 2, 1704067200, 1711929600), // Jan..March
        (0, 0, 0, 2678400),
        (-1, 0, -2678400, 0),
        (-62167219200, 0, -62167219200, -62164540800), // year zero January
    ] {
        let window = LocalWindow::containing(LocalGrain::Month, anchor, preceding).unwrap();
        assert_eq!(
            (window.start(), window.end()),
            (start, end),
            "{anchor}/{preceding}"
        );
    }
    assert_eq!(LocalGrain::Month.fixed_seconds(), None);
    for (anchor, preceding) in [(0, -1), (0, i64::MAX), (i64::MIN, 0), (i64::MAX, 0)] {
        assert_eq!(
            LocalWindow::containing(LocalGrain::Month, anchor, preceding),
            Err(Error("INVALID_TIME_WINDOW"))
        );
    }
    // No per-month loop; even large spans are arithmetic, then native horizon checks.
    assert!(LocalWindow::containing(LocalGrain::Month, 0, 1_000_000_000).is_ok());
}

#[test]
fn independent_datetime_corpus_covers_centuries_and_preceding_months() {
    let corpus: serde_json::Value = serde_json::from_slice(include_bytes!(
        "../../../tests/fixtures/calendar/monthly/gregorian-vectors.json"
    ))
    .unwrap();
    let vectors = corpus["vectors"].as_array().unwrap();
    assert!(vectors.len() > 1000);
    for vector in vectors {
        let window = LocalWindow::containing(
            LocalGrain::Month,
            vector["anchor"].as_i64().unwrap(),
            vector["preceding"].as_i64().unwrap(),
        )
        .unwrap();
        assert_eq!(
            (window.start(), window.end()),
            (
                vector["start"].as_i64().unwrap(),
                vector["end"].as_i64().unwrap()
            ),
            "{vector}"
        );
    }
}

#[test]
fn month_query_strict_presence_types_budget_and_nonmutation() {
    let raw = json!({"axis_binding_id":format!("partition_time_axis:sha256:{}", "a".repeat(64)),
        "grain":"MONTH","anchor_local_seconds":"1707955200","preceding_grains":"1"});
    let before = raw.clone();
    let mut cost = 0;
    let query = TimeWindowQuery::parse(&raw, limits(), &mut |n| {
        cost += n;
        Ok(())
    })
    .unwrap();
    assert_eq!(
        (query.window.start(), query.window.end()),
        (1704067200, 1709251200)
    );
    for budget in [0, cost - 1, cost] {
        let mut left = budget;
        assert_eq!(
            TimeWindowQuery::parse(&raw, limits(), &mut |n| {
                left = left.checked_sub(n).ok_or(Error("RESOURCE_LIMIT"))?;
                Ok(())
            })
            .is_ok(),
            budget == cost
        );
    }
    for field in [
        "axis_binding_id",
        "grain",
        "anchor_local_seconds",
        "preceding_grains",
    ] {
        for bad in [
            json!(null),
            json!(true),
            json!(1),
            json!({}),
            json!(""),
            json!("00"),
        ] {
            let mut candidate = raw.clone();
            candidate[field] = bad;
            let original = candidate.clone();
            assert!(TimeWindowQuery::parse(&candidate, limits(), &mut |_| Ok(())).is_err());
            assert_eq!(candidate, original);
        }
        let mut missing = raw.clone();
        missing.as_object_mut().unwrap().remove(field);
        assert!(TimeWindowQuery::parse(&missing, limits(), &mut |_| Ok(())).is_err());
    }
    assert_eq!(raw, before);
}

#[test]
fn real_pinned_new_york_month_keeps_transition_intersections_and_unique_boundaries() {
    // Exact repository-pinned IANA TZif; expected 2024 March endpoints are
    // 2024-03-01T05:00Z and 2024-04-01T04:00Z, not computed by this compiler.
    let raw = include_bytes!("../../../tests/fixtures/calendar/monthly/America_New_York.tzif");
    let calendar = PinnedCalendar::from_tzif_with_future_rules(
        raw,
        1672531200,
        1735689600,
        limits(),
        &mut |_| Ok(()),
    )
    .unwrap();
    let window = LocalWindow::containing(LocalGrain::Month, 1710460800, 0).unwrap();
    let intervals = calendar
        .resolve_local_window_unique_boundaries(window, limits(), &mut |_| Ok(()))
        .unwrap();
    assert_eq!(intervals.first().unwrap().start_utc, 1709269200);
    assert_eq!(intervals.last().unwrap().end_utc, 1711944000);
    assert_eq!(intervals.len(), 2);
    assert_eq!(intervals[0].end_utc, 1710054000); // 2024-03-10T07:00Z
    assert_eq!(intervals[1].start_utc, 1710054000);
    assert_eq!(
        intervals
            .iter()
            .map(|i| i.end_utc - i.start_utc)
            .sum::<i64>(),
        31 * 86400 - 3600
    );
    let day = LocalWindow::containing(LocalGrain::Day, 1710028800, 0).unwrap();
    let intervals = calendar
        .resolve_local_window(day, limits(), &mut |_| Ok(()))
        .unwrap();
    assert_eq!(
        intervals
            .iter()
            .map(|i| i.end_utc - i.start_utc)
            .sum::<i64>(),
        23 * 3600
    );
    assert!(
        calendar
            .resolve_local(1710037800, &mut |_| Ok(()))
            .unwrap()
            .is_empty()
    ); // March 10 02:30 gap
    assert_eq!(
        calendar.resolve_local(1730597400, &mut |_| Ok(())).unwrap(),
        [1730611800, 1730615400]
    ); // Nov 3 01:30 fold
}

#[test]
fn real_pinned_midnight_gap_and_fold_at_month_boundaries_refuse_without_selection() {
    let raw = include_bytes!("../../../tests/fixtures/calendar/monthly/America_Havana.tzif");
    let calendar = PinnedCalendar::from_tzif_with_future_rules(
        raw,
        946684800,
        1483228800,
        limits(),
        &mut |_| Ok(()),
    )
    .unwrap();
    for (anchor, code) in [
        (986083200, "NONEXISTENT_CALENDAR_BOUNDARY"), // 2001-04-01 civil midnight
        (1446336000, "AMBIGUOUS_CALENDAR_BOUNDARY"),
    ] {
        // 2015-11-01 civil midnight
        let window = LocalWindow::containing(LocalGrain::Month, anchor, 0).unwrap();
        assert_eq!(
            calendar.resolve_local_window_unique_boundaries(window, limits(), &mut |_| Ok(())),
            Err(Error(code))
        );
    }
}

#[test]
fn month_closing_boundary_does_not_assume_the_last_interval_offset() {
    let window = LocalWindow::containing(LocalGrain::Month, 0, 0).unwrap();
    assert_eq!(window.end(), 2678400);
    for (offsets, expected) in [
        ([0i32, 3600], Some("NONEXISTENT_CALENDAR_BOUNDARY")),
        ([3600i32, 0], Some("AMBIGUOUS_CALENDAR_BOUNDARY")),
        ([0i32, 0], None),
    ] {
        let mut raw = b"TZif\0".to_vec();
        raw.extend_from_slice(&[0; 15]);
        for count in [0u32, 0, 0, 3, 2, 4] {
            raw.extend_from_slice(&count.to_be_bytes());
        }
        for at in [-86400i32, 2678400, 6000000] {
            raw.extend_from_slice(&at.to_be_bytes());
        }
        raw.extend_from_slice(&[0, 1, 1]);
        for (index, offset) in offsets.iter().enumerate() {
            raw.extend_from_slice(&offset.to_be_bytes());
            raw.extend_from_slice(&[0, index as u8 * 2]);
        }
        raw.extend_from_slice(b"X\0Y\0");
        let calendar =
            PinnedCalendar::from_tzif(&raw, -86400, 2678400, limits(), &mut |_| Ok(())).unwrap();
        let resolved =
            calendar.resolve_local_window_unique_boundaries(window, limits(), &mut |_| Ok(()));
        match expected {
            Some(code) => assert_eq!(resolved, Err(Error(code))),
            None => assert_eq!(resolved.unwrap().last().unwrap().end_utc, 2678400),
        }
    }
    // The existing finite POSIX compiler must also prove the actual offset at
    // an exclusive horizon endpoint: J60/0 starts DST on March 1, including 2000.
    let fixture: serde_json::Value = serde_json::from_slice(include_bytes!(
        "../../../tests/fixtures/partitions/posix-calendar-libc-v2.json"
    ))
    .unwrap();
    let case = fixture["cases"]
        .as_array()
        .unwrap()
        .iter()
        .find(|case| case["rule"] == "AAA0BBB-1,J60/0,J300/0")
        .unwrap();
    let raw: Vec<u8> = case["tzif_hex"]
        .as_str()
        .unwrap()
        .as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
        .collect();
    let calendar = PinnedCalendar::from_tzif_with_future_rules(
        &raw,
        946684800,
        951868800,
        limits(),
        &mut |_| Ok(()),
    )
    .unwrap();
    let february = LocalWindow::containing(LocalGrain::Month, 949363200, 0).unwrap();
    assert_eq!(february.end(), 951868800);
    assert_eq!(
        calendar.resolve_local_window_unique_boundaries(february, limits(), &mut |_| Ok(())),
        Err(Error("NONEXISTENT_CALENDAR_BOUNDARY"))
    );
}
