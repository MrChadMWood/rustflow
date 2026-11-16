use flow_model::{Error, Limits, calendar::PinnedCalendar};

fn limits() -> Limits {
    Limits {
        bytes: 16384,
        depth: 32,
        nodes: 4096,
        integer_digits: 64,
    }
}

fn tzif() -> Vec<u8> {
    let mut raw = b"TZif\0".to_vec();
    raw.extend_from_slice(&[0; 15]);
    for count in [0u32, 0, 0, 4, 2, 8] {
        raw.extend_from_slice(&count.to_be_bytes());
    }
    for at in [-10000i32, 0, 3600, 10000] {
        raw.extend_from_slice(&at.to_be_bytes());
    }
    raw.extend_from_slice(&[0, 1, 0, 1]);
    raw.extend_from_slice(&0i32.to_be_bytes());
    raw.extend_from_slice(&[0, 0]);
    raw.extend_from_slice(&3600i32.to_be_bytes());
    raw.extend_from_slice(&[1, 4]);
    raw.extend_from_slice(b"STD\0DST\0");
    raw
}

#[test]
fn pinned_calendar_distinguishes_gap_fold_and_unproven_horizon() {
    let raw = tzif();
    let mut costs = Vec::new();
    let calendar = PinnedCalendar::from_tzif(&raw, -10000, 10000, limits(), &mut |n| {
        costs.push(n);
        Ok(())
    })
    .unwrap();
    assert_eq!(calendar.intervals().len(), 3);
    assert_eq!(calendar.intervals()[2].offset_seconds, 0);
    let mut charge = |_| Ok(());
    assert_eq!(
        calendar.resolve_local(1800, &mut charge).unwrap(),
        Vec::<i64>::new()
    );
    assert_eq!(
        calendar.resolve_local(4000, &mut charge).unwrap(),
        vec![400, 4000]
    );
    assert_eq!(
        calendar.resolve_local(-5000, &mut charge).unwrap(),
        vec![-5000]
    );
    assert_eq!(
        calendar.resolve_local(10000, &mut charge),
        Err(Error("CALENDAR_HORIZON_UNPROVEN"))
    );
    assert_eq!(
        PinnedCalendar::from_tzif(&raw, -10000, 10001, limits(), &mut charge).err(),
        Some(Error("CALENDAR_HORIZON_UNPROVEN"))
    );
    let same = PinnedCalendar::from_tzif(&raw, -10000, 10000, limits(), &mut charge).unwrap();
    assert_eq!(calendar.contract_id(), same.contract_id());
    let narrow = PinnedCalendar::from_tzif(&raw, -9000, 9000, limits(), &mut charge).unwrap();
    assert_ne!(calendar.contract_id(), narrow.contract_id());
    assert_eq!(calendar.source_digest(), narrow.source_digest());
    assert!(costs.iter().sum::<usize>() > raw.len());
}

#[test]
fn tzif_bounds_malformed_tables_and_work_refuse_without_calendar() {
    let raw = tzif();
    let mut unterminated = raw.clone();
    unterminated[40..44].copy_from_slice(&9u32.to_be_bytes());
    unterminated.push(b'X');
    assert!(matches!(
        PinnedCalendar::from_tzif(&unterminated, -10000, 10000, limits(), &mut |_| Ok(())),
        Err(Error("INVALID_TZIF"))
    ));
    for end in 0..raw.len() {
        assert!(
            PinnedCalendar::from_tzif(&raw[..end], -10000, 10000, limits(), &mut |_| Ok(()))
                .is_err()
        );
    }
    let mut budget = raw.len();
    assert!(matches!(
        PinnedCalendar::from_tzif(&raw, -10000, 10000, limits(), &mut |cost| {
            budget = budget.checked_sub(cost).ok_or(Error("RESOURCE_LIMIT"))?;
            Ok(())
        }),
        Err(Error("RESOURCE_LIMIT"))
    ));
    let mut leaps = raw.clone();
    leaps[28..32].copy_from_slice(&1u32.to_be_bytes());
    assert!(matches!(
        PinnedCalendar::from_tzif(&leaps, -10000, 10000, limits(), &mut |_| Ok(())),
        Err(Error("UNSUPPORTED_CALENDAR_LEAP_SECONDS"))
    ));
    let mut invalid = raw.clone();
    invalid[60] = 2;
    assert!(matches!(
        PinnedCalendar::from_tzif(&invalid, -10000, 10000, limits(), &mut |_| Ok(())),
        Err(Error("INVALID_TZIF"))
    ));
    assert!(matches!(
        PinnedCalendar::from_tzif(
            &raw,
            -10000,
            10000,
            Limits {
                bytes: raw.len() - 1,
                ..limits()
            },
            &mut |_| Ok(())
        ),
        Err(Error("RESOURCE_LIMIT"))
    ));
}

fn modern(version: u8) -> Vec<u8> {
    let old = tzif();
    let mut result = old.clone();
    result[4] = version;
    let mut header = old[..44].to_vec();
    header[4] = version;
    result.extend_from_slice(&header);
    for at in [-10000i64, 0, 3600, 10000] {
        result.extend_from_slice(&at.to_be_bytes());
    }
    result.extend_from_slice(&old[60..]);
    result.extend_from_slice(b"\n\n");
    result
}

#[test]
fn unspecified_designations_never_become_known_time_or_false_gaps() {
    let mut raw = tzif();
    let chars = 44 + 16 + 4 + 12;
    raw[chars..chars + 4].copy_from_slice(b"-00\0");
    assert!(matches!(
        PinnedCalendar::from_tzif(&raw, -10000, 10000, limits(), &mut |_| Ok(())),
        Err(Error("CALENDAR_LOCAL_TIME_UNSPECIFIED"))
    ));
    let mut zero = b"TZif\0".to_vec();
    zero.extend_from_slice(&[0; 15]);
    for count in [0u32, 0, 0, 0, 1, 4] {
        zero.extend_from_slice(&count.to_be_bytes());
    }
    zero.extend_from_slice(&0i32.to_be_bytes());
    zero.extend_from_slice(&[0, 0]);
    zero.extend_from_slice(b"-00\0");
    assert!(matches!(
        PinnedCalendar::from_tzif(&zero, -10000, 10000, limits(), &mut |_| Ok(())),
        Err(Error("CALENDAR_LOCAL_TIME_UNSPECIFIED"))
    ));
    // Only the excluded final sentinel is unspecified; the finite interior is known.
    let mut sentinel = tzif();
    sentinel[chars + 4..chars + 8].copy_from_slice(b"-00\0");
    sentinel[61] = 0; // Remove the interior use of this time type.
    let calendar =
        PinnedCalendar::from_tzif(&sentinel, -10000, 10000, limits(), &mut |_| Ok(())).unwrap();
    assert_eq!(
        calendar.resolve_local(4000, &mut |_| Ok(())).unwrap(),
        vec![4000]
    );
}

#[test]
fn modern_tables_and_malformed_footer_offset_or_indicators_reach_their_gates() {
    for version in *b"23" {
        let raw = modern(version);
        let calendar =
            PinnedCalendar::from_tzif(&raw, -10000, 10000, limits(), &mut |_| Ok(())).unwrap();
        assert_eq!(
            calendar.resolve_local(4000, &mut |_| Ok(())).unwrap(),
            vec![400, 4000]
        );
        let mut invalid = raw.clone();
        let body = tzif().len() + 44;
        let types = body + 4 * 8 + 4;
        invalid[types..types + 4].copy_from_slice(&i32::MIN.to_be_bytes());
        assert!(matches!(
            PinnedCalendar::from_tzif(&invalid, -10000, 10000, limits(), &mut |_| Ok(())),
            Err(Error("INVALID_TZIF"))
        ));
        let mut invalid = raw[..raw.len() - 2].to_vec();
        invalid.extend_from_slice(b"\nBAD\0RULE\n");
        assert!(matches!(
            PinnedCalendar::from_tzif(&invalid, -10000, 10000, limits(), &mut |_| Ok(())),
            Err(Error("INVALID_TZIF"))
        ));
        let mut unsupported = raw[..raw.len() - 2].to_vec();
        unsupported.extend_from_slice(b"\nEST5EDT,M3.2.0,M11.1.0\n");
        assert!(matches!(
            PinnedCalendar::from_tzif(&unsupported, -10000, 10000, limits(), &mut |_| Ok(())),
            Err(Error("UNSUPPORTED_CALENDAR_FUTURE_RULES"))
        ));
    }
    let mut flags = tzif();
    flags[20..24].copy_from_slice(&2u32.to_be_bytes());
    flags.extend_from_slice(&[1, 0]);
    assert!(matches!(
        PinnedCalendar::from_tzif(&flags, -10000, 10000, limits(), &mut |_| Ok(())),
        Err(Error("INVALID_TZIF"))
    ));
}

#[test]
fn every_calendar_preparation_and_local_query_charge_can_refuse_without_partial_result() {
    let raw = modern(b'3');
    let mut charges = Vec::new();
    let calendar = PinnedCalendar::from_tzif(&raw, -10000, 10000, limits(), &mut |n| {
        charges.push(n);
        Ok(())
    })
    .unwrap();
    for deny in 0..charges.len() {
        let mut index = 0;
        assert!(matches!(
            PinnedCalendar::from_tzif(&raw, -10000, 10000, limits(), &mut |_| {
                let current = index;
                index += 1;
                if current == deny {
                    Err(Error("RESOURCE_LIMIT"))
                } else {
                    Ok(())
                }
            }),
            Err(Error("RESOURCE_LIMIT"))
        ));
        assert_eq!(index, deny + 1);
    }
    let mut costs = Vec::new();
    assert_eq!(
        calendar
            .resolve_local(4000, &mut |n| {
                costs.push(n);
                Ok(())
            })
            .unwrap(),
        vec![400, 4000]
    );
    for deny in 0..costs.len() {
        let mut index = 0;
        assert_eq!(
            calendar.resolve_local(4000, &mut |_| {
                let current = index;
                index += 1;
                if current == deny {
                    Err(Error("RESOURCE_LIMIT"))
                } else {
                    Ok(())
                }
            }),
            Err(Error("RESOURCE_LIMIT"))
        );
    }
    assert_eq!(
        calendar.resolve_local(4000, &mut |_| Ok(())).unwrap(),
        vec![400, 4000]
    );
}
