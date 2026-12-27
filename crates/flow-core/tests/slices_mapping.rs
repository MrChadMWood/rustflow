//! Port mappings (PT-02): every mapping kind, slice state, diagnostic and
//! the partition cycle rules.

use flow_core::{
    slices::{
        AssetEdge, Binding, Code, DimensionSource, Domain, Domains, Error, Extent, Grain, Mapping,
        Members, MultiDomain, PORT_SLICES, Pinned, Selection, Selections, Slice, SliceState,
        StaticDomain, TimeDomain, TimeSpec, check_bindings, check_cycles, infer, lies_before,
        map_slices, validate,
    },
    tick::{Offsets, parse_rfc3339},
};
use std::collections::BTreeMap;

fn at(text: &str) -> i64 {
    parse_rfc3339(text).unwrap()
}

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

fn time(grain: Grain, zone: &str) -> Domain {
    let offsets = if zone == "UTC" {
        Offsets::Fixed
    } else {
        new_york()
    };
    Domain::Time(TimeDomain::new(TimeSpec::new(grain, zone), offsets).unwrap())
}

fn domains() -> Domains {
    let mut d = Domains::new();
    d.insert("day", time(Grain::Day, "America/New_York"))
        .unwrap();
    d.insert("day-copy", time(Grain::Day, "America/New_York"))
        .unwrap();
    d.insert("day-utc", time(Grain::Day, "UTC")).unwrap();
    d.insert("hour", time(Grain::Hour, "America/New_York"))
        .unwrap();
    d.insert("hour-utc", time(Grain::Hour, "UTC")).unwrap();
    d.insert("month", time(Grain::Month, "America/New_York"))
        .unwrap();
    d.insert(
        "region",
        Domain::Static(StaticDomain::new(keys(&["us", "eu", "apac"])).unwrap()),
    )
    .unwrap();
    d.insert("customer", Domain::Dynamic).unwrap();
    d.insert("tenant", Domain::Dynamic).unwrap();
    d.insert(
        "sales",
        Domain::Multi(MultiDomain {
            dimensions: vec![
                ("date".into(), "day".into()),
                ("region".into(), "region".into()),
            ],
        }),
    )
    .unwrap();
    d.insert(
        "accounts",
        Domain::Multi(MultiDomain {
            dimensions: vec![
                ("date".into(), "day".into()),
                ("customer".into(), "customer".into()),
            ],
        }),
    )
    .unwrap();
    d
}

/// `acme` and `globex` are members; `initech` was retired.
fn members() -> Members {
    Members::new()
        .with("customer", &[("acme", 1), ("globex", 3)])
        .with("tenant", &[("t1", 1)])
}

fn keys(list: &[&str]) -> Vec<String> {
    list.iter().map(|key| (*key).to_owned()).collect()
}

const CUT: &str = "2024-12-01T00:00:00Z";

struct World {
    domains: Domains,
    members: Members,
    selections: Selections,
}

impl World {
    fn new() -> Self {
        Self {
            domains: domains(),
            members: members(),
            selections: Selections::new(),
        }
    }

    fn pinned(&self) -> Pinned<'_> {
        Pinned {
            cut_s: at(CUT),
            membership: &self.members,
            selections: &self.selections,
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn map(
        &self,
        mapping: &Mapping,
        down: Option<&str>,
        up: Option<&str>,
        extent: &Extent,
        down_keys: &[&str],
        limit: usize,
    ) -> Result<Vec<Slice>, Error> {
        map_slices(
            &self.domains,
            mapping,
            down,
            up,
            extent,
            &keys(down_keys),
            &self.pinned(),
            limit,
        )
    }

    fn required(&self, mapping: &Mapping, down: &str, up: &str, down_keys: &[&str]) -> Vec<String> {
        let slices = self
            .map(
                mapping,
                Some(down),
                Some(up),
                &Extent::default(),
                down_keys,
                PORT_SLICES,
            )
            .unwrap();
        assert!(
            slices.iter().all(|s| s.state == SliceState::Required),
            "{slices:?}"
        );
        slices.into_iter().map(|s| s.key).collect()
    }
}

fn code<T: std::fmt::Debug>(result: Result<T, Error>) -> Code {
    result.unwrap_err().code().expect("a diagnostic")
}

#[test]
fn identity_needs_equal_key_spaces() {
    let w = World::new();
    assert_eq!(
        infer(&w.domains, Some("day"), Some("day")).unwrap(),
        Mapping::Identity
    );
    // A different name with an equal definition and table is the same space.
    assert_eq!(
        infer(&w.domains, Some("day"), Some("day-copy")).unwrap(),
        Mapping::Identity
    );
    assert_eq!(
        w.required(
            &Mapping::Identity,
            "day",
            "day-copy",
            &["2024-11-03", "2024-11-01"]
        ),
        ["2024-11-01", "2024-11-03"]
    );
    assert_eq!(
        code(validate(
            &w.domains,
            &Mapping::Identity,
            Some("day"),
            Some("day-utc")
        )),
        Code::MappingIncompatible
    );
    assert_eq!(
        code(validate(
            &w.domains,
            &Mapping::Identity,
            Some("customer"),
            Some("tenant")
        )),
        Code::MappingIncompatible
    );
}

#[test]
fn window_maps_every_intersecting_upstream_window() {
    let w = World::new();
    // Hourly into daily: inferred; the fold day needs 25 hours.
    let inferred = infer(&w.domains, Some("day"), Some("hour")).unwrap();
    assert_eq!(inferred, Mapping::window(0, 1));
    let hours = w.required(&inferred, "day", "hour", &["2024-11-03"]);
    assert_eq!(hours.len(), 25);
    assert_eq!(hours[0], "2024-11-03T04:00Z");
    assert_eq!(hours[24], "2024-11-04T04:00Z");
    assert_eq!(
        w.required(&inferred, "day", "hour", &["2024-03-10"]).len(),
        23
    );
    // UTC hours under a New York day: the same instants, another timezone.
    assert_eq!(
        w.required(&inferred, "day", "hour-utc", &["2024-11-03"])
            .len(),
        25
    );
    // A UTC day under New York days intersects two New York days.
    assert_eq!(
        w.required(&inferred, "day-utc", "day", &["2024-11-03"]),
        ["2024-11-02", "2024-11-03"]
    );
    // Daily into monthly: every day of the month; monthly into daily: one.
    assert_eq!(
        w.required(&inferred, "month", "day", &["2024-10"]).len(),
        31
    );
    assert_eq!(
        w.required(&inferred, "day", "month", &["2024-10-03"]),
        ["2024-10"]
    );
    // Previous partition, and a trailing week.
    assert_eq!(
        w.required(&Mapping::window(-1, 1), "day", "day", &["2024-11-03"]),
        ["2024-11-02"]
    );
    let week = w.required(&Mapping::window(0, 7), "day", "day", &["2024-11-03"]);
    assert_eq!(week.first().unwrap(), "2024-10-28");
    assert_eq!(week.last().unwrap(), "2024-11-03");
    assert_eq!(week.len(), 7);
    // Several downstream keys: the union, distinct, in time order.
    assert_eq!(
        w.required(
            &Mapping::window(-1, 2),
            "day",
            "day",
            &["2024-11-03", "2024-11-02"]
        ),
        ["2024-10-31", "2024-11-01", "2024-11-02"]
    );
    // The previous month of a day: the whole of October.
    assert_eq!(
        w.required(&Mapping::window(-1, 1), "month", "day", &["2024-11"])
            .len(),
        31
    );
    for bad in [Mapping::window(0, 0), Mapping::window(20_000, 1)] {
        assert_eq!(
            code(validate(&w.domains, &bad, Some("day"), Some("day"))),
            Code::MappingIncompatible
        );
    }
    assert_eq!(
        code(validate(
            &w.domains,
            &Mapping::window(0, 1),
            Some("region"),
            Some("day")
        )),
        Code::MappingIncompatible
    );
}

#[test]
fn static_relations_are_bounded_and_never_empty() {
    let w = World::new();
    let relation: BTreeMap<String, Vec<String>> = [
        ("us".to_owned(), keys(&["acme", "initech"])),
        ("eu".to_owned(), keys(&["globex"])),
    ]
    .into();
    let mapping = Mapping::Static { relation };
    validate(&w.domains, &mapping, Some("region"), Some("customer")).unwrap();
    let slices = w
        .map(
            &mapping,
            Some("region"),
            Some("customer"),
            &Extent::default(),
            &["us", "eu"],
            PORT_SLICES,
        )
        .unwrap();
    assert_eq!(
        slices,
        [
            Slice {
                key: "acme".into(),
                state: SliceState::Required
            },
            Slice {
                key: "globex".into(),
                state: SliceState::Required
            },
            Slice {
                key: "initech".into(),
                state: SliceState::Nonexistent
            },
        ]
    );
    // A key with no entry is unresolved, never empty.
    assert_eq!(
        code(w.map(
            &mapping,
            Some("region"),
            Some("customer"),
            &Extent::default(),
            &["apac"],
            PORT_SLICES
        )),
        Code::MappingUnresolved
    );
    let too_many: BTreeMap<String, Vec<String>> = [(
        "us".to_owned(),
        (0..1025).map(|n| format!("c{n}")).collect(),
    )]
    .into();
    for (relation, expected) in [
        (too_many, Code::MappingIncompatible),
        (
            [("us".to_owned(), Vec::new())].into(),
            Code::MappingIncompatible,
        ),
        (
            [("us".to_owned(), keys(&["a", "a"]))].into(),
            Code::MappingIncompatible,
        ),
        ([("mars".to_owned(), keys(&["a"]))].into(), Code::KeyInvalid),
        ([("us".to_owned(), keys(&["a|b"]))].into(), Code::KeyInvalid),
        (BTreeMap::new(), Code::MappingIncompatible),
    ] {
        assert_eq!(
            code(validate(
                &w.domains,
                &Mapping::Static { relation },
                Some("region"),
                Some("customer")
            )),
            expected
        );
    }
    let exactly: BTreeMap<String, Vec<String>> = [(
        "us".to_owned(),
        (0..1024).map(|n| format!("c{n}")).collect(),
    )]
    .into();
    validate(
        &w.domains,
        &Mapping::Static { relation: exactly },
        Some("region"),
        Some("customer"),
    )
    .unwrap();
}

#[test]
fn all_and_latest_read_the_pin() {
    let w = World::new();
    assert_eq!(
        w.required(&Mapping::All, "day", "customer", &["2024-11-03"]),
        ["acme", "globex"]
    );
    assert_eq!(
        w.required(&Mapping::All, "day", "region", &["2024-11-03"]),
        ["apac", "eu", "us"]
    );
    let since = Extent {
        start_s: Some(at("2024-11-25T05:00:00Z")),
        ..Extent::default()
    };
    let days = w
        .map(
            &Mapping::All,
            Some("day"),
            Some("day"),
            &since,
            &["2024-12-05"],
            PORT_SLICES,
        )
        .unwrap();
    // Closed at the cut (2024-12-01T00:00Z): 25 to 29 November; the 30th
    // ends at 05:00Z.
    let got: Vec<&str> = days.iter().map(|s| s.key.as_str()).collect();
    assert_eq!(
        got,
        [
            "2024-11-25",
            "2024-11-26",
            "2024-11-27",
            "2024-11-28",
            "2024-11-29"
        ]
    );
    assert_eq!(
        code(w.map(&Mapping::All, Some("day"), Some("day"), &since, &[], 3)),
        Code::SelectionTooLarge
    );
    let message = w
        .map(&Mapping::All, Some("day"), Some("day"), &since, &[], 3)
        .unwrap_err()
        .to_string();
    assert!(message.contains("rflow backfills"), "{message}");
    // latest(n): the last n members at the cut.
    let latest = |n, extent: &Extent, up| -> Vec<String> {
        w.map(
            &Mapping::Latest { n },
            None,
            Some(up),
            extent,
            &[],
            PORT_SLICES,
        )
        .unwrap()
        .into_iter()
        .map(|s| s.key)
        .collect()
    };
    assert_eq!(
        latest(3, &Extent::default(), "day"),
        ["2024-11-27", "2024-11-28", "2024-11-29"]
    );
    let open = Extent {
        include_open: true,
        ..Extent::default()
    };
    assert_eq!(latest(2, &open, "day"), ["2024-11-29", "2024-11-30"]);
    let excluded = Extent {
        exclude: ["2024-11-28".to_owned()].into(),
        ..Extent::default()
    };
    assert_eq!(latest(2, &excluded, "day"), ["2024-11-27", "2024-11-29"]);
    let ended = Extent {
        end_s: Some(at("2024-06-01T04:00:00Z")),
        ..Extent::default()
    };
    assert_eq!(latest(1, &ended, "day"), ["2024-05-31"]);
    let short = Extent {
        start_s: Some(at("2024-11-28T05:00:00Z")),
        ..Extent::default()
    };
    assert_eq!(latest(5, &short, "day"), ["2024-11-28", "2024-11-29"]);
    assert_eq!(latest(2, &Extent::default(), "region"), ["apac", "eu"]);
    assert_eq!(latest(1, &Extent::default(), "customer"), ["globex"]);
    assert_eq!(
        code(w.map(
            &Mapping::Latest { n: 10 },
            None,
            Some("day"),
            &Extent::default(),
            &[],
            5
        )),
        Code::SelectionTooLarge
    );
    for mapping in [Mapping::Latest { n: 0 }, Mapping::All] {
        let up = if mapping == Mapping::All {
            "sales"
        } else {
            "day"
        };
        assert_eq!(
            code(validate(&w.domains, &mapping, Some("day"), Some(up))),
            Code::MappingIncompatible
        );
    }
}

#[test]
fn slice_states_are_required_nonexistent_or_out_of_range() {
    let w = World::new();
    let extent = Extent {
        start_s: Some(at("2024-11-02T04:00:00Z")),
        end_s: Some(at("2024-12-31T05:00:00Z")),
        exclude: ["2024-11-05".to_owned()].into(),
        include_open: false,
    };
    let slices = w
        .map(
            &Mapping::Identity,
            Some("day"),
            Some("day"),
            &extent,
            &[
                "2024-11-01",
                "2024-11-02",
                "2024-11-05",
                "2024-11-30",
                "2024-12-31",
            ],
            PORT_SLICES,
        )
        .unwrap();
    let states: Vec<(&str, &str)> = slices
        .iter()
        .map(|s| (s.key.as_str(), s.state.as_str()))
        .collect();
    assert_eq!(
        states,
        [
            ("2024-11-01", "out_of_range"),
            ("2024-11-02", "required"),
            ("2024-11-05", "out_of_range"),
            // Open at the cut: not yet a member.
            ("2024-11-30", "nonexistent"),
            ("2024-12-31", "out_of_range"),
        ]
    );
    let open = Extent {
        include_open: true,
        ..Extent::default()
    };
    let slices = w
        .map(
            &Mapping::Identity,
            Some("day"),
            Some("day"),
            &open,
            &["2024-11-30", "2024-12-02"],
            PORT_SLICES,
        )
        .unwrap();
    assert_eq!(slices[0].state, SliceState::Required);
    assert_eq!(slices[1].state, SliceState::Nonexistent);
    // A retired dynamic key is nonexistent.
    assert_eq!(
        w.map(
            &Mapping::Identity,
            Some("customer"),
            Some("customer"),
            &Extent::default(),
            &["initech"],
            PORT_SLICES
        )
        .unwrap()[0]
            .state,
        SliceState::Nonexistent
    );
}

#[test]
fn multi_maps_match_project_and_broadcast_dimensions() {
    let w = World::new();
    // Projection: a multi downstream into one of its dimensions.
    let project = infer(&w.domains, Some("sales"), Some("day")).unwrap();
    assert_eq!(
        w.required(
            &project,
            "sales",
            "day",
            &["2024-11-03|us", "2024-11-03|eu"]
        ),
        ["2024-11-03"]
    );
    assert_eq!(
        w.required(
            &infer(&w.domains, Some("sales"), Some("region")).unwrap(),
            "sales",
            "region",
            &["2024-11-03|us", "2024-11-04|us"]
        ),
        ["us"]
    );
    // Equal dimension names and domains match.
    assert_eq!(
        infer(&w.domains, Some("sales"), Some("sales")).unwrap(),
        Mapping::Identity
    );
    // An upstream dimension with no downstream source needs explicit all.
    assert_eq!(
        code(infer(&w.domains, Some("day"), Some("sales"))),
        Code::BroadcastRequired
    );
    assert_eq!(
        code(infer(&w.domains, Some("sales"), Some("accounts"))),
        Code::BroadcastRequired
    );
    let undeclared = Mapping::Multi {
        dimensions: [(
            "date".to_owned(),
            DimensionSource::Match {
                from: "day".into(),
                mapping: Box::new(Mapping::Identity),
            },
        )]
        .into(),
    };
    assert_eq!(
        code(validate(
            &w.domains,
            &undeclared,
            Some("day"),
            Some("sales")
        )),
        Code::BroadcastRequired
    );
    let broadcast = Mapping::Multi {
        dimensions: [
            (
                "date".to_owned(),
                DimensionSource::Match {
                    from: "day".into(),
                    mapping: Box::new(Mapping::Identity),
                },
            ),
            ("region".to_owned(), DimensionSource::All),
        ]
        .into(),
    };
    assert_eq!(
        w.required(&broadcast, "day", "sales", &["2024-11-03"]),
        ["2024-11-03|apac", "2024-11-03|eu", "2024-11-03|us"]
    );
    assert_eq!(
        code(w.map(
            &broadcast,
            Some("day"),
            Some("sales"),
            &Extent::default(),
            &["2024-11-03"],
            2
        )),
        Code::SelectionTooLarge
    );
    // A per-dimension window and a broadcast over dynamic members.
    let previous = Mapping::Multi {
        dimensions: [
            (
                "date".to_owned(),
                DimensionSource::Match {
                    from: "date".into(),
                    mapping: Box::new(Mapping::window(-1, 1)),
                },
            ),
            ("customer".to_owned(), DimensionSource::All),
        ]
        .into(),
    };
    validate(&w.domains, &previous, Some("sales"), Some("accounts")).unwrap();
    assert_eq!(
        w.required(&previous, "sales", "accounts", &["2024-11-03|us"]),
        ["2024-11-02|acme", "2024-11-02|globex"]
    );
    // Coordinate states: a retired dimension key and an excluded coordinate.
    let extent = Extent {
        exclude: ["2024-11-03|acme".to_owned()].into(),
        ..Extent::default()
    };
    let slices = w
        .map(
            &Mapping::Identity,
            Some("accounts"),
            Some("accounts"),
            &extent,
            &["2024-11-03|acme", "2024-11-03|initech", "2024-11-03|globex"],
            PORT_SLICES,
        )
        .unwrap();
    let states: Vec<SliceState> = slices.iter().map(|s| s.state).collect();
    assert_eq!(
        states,
        [
            SliceState::OutOfRange,
            SliceState::Required,
            SliceState::Nonexistent
        ]
    );
    // Malformed maps.
    for (mapping, expected) in [
        (
            Mapping::Multi {
                dimensions: [("planet".to_owned(), DimensionSource::All)].into(),
            },
            Code::MappingIncompatible,
        ),
        (
            Mapping::Multi {
                dimensions: [
                    (
                        "date".to_owned(),
                        DimensionSource::Match {
                            from: "nope".into(),
                            mapping: Box::new(Mapping::Identity),
                        },
                    ),
                    ("region".to_owned(), DimensionSource::All),
                ]
                .into(),
            },
            Code::MappingIncompatible,
        ),
        (
            Mapping::Multi {
                dimensions: [
                    (
                        "date".to_owned(),
                        DimensionSource::Match {
                            from: "day".into(),
                            mapping: Box::new(Mapping::Whole),
                        },
                    ),
                    ("region".to_owned(), DimensionSource::All),
                ]
                .into(),
            },
            Code::MappingIncompatible,
        ),
    ] {
        assert_eq!(
            code(validate(&w.domains, &mapping, Some("day"), Some("sales"))),
            expected
        );
    }
}

#[test]
fn whole_covers_unpartitioned_sides() {
    let mut w = World::new();
    assert_eq!(
        infer(&w.domains, None, Some("day")).unwrap(),
        Mapping::Whole
    );
    assert_eq!(
        infer(&w.domains, Some("day"), None).unwrap(),
        Mapping::Whole
    );
    // An unpartitioned upstream is one slice, the whole asset.
    assert_eq!(
        w.map(
            &Mapping::Whole,
            Some("day"),
            None,
            &Extent::default(),
            &["2024-11-03"],
            PORT_SLICES
        )
        .unwrap(),
        [Slice {
            key: String::new(),
            state: SliceState::Required
        }]
    );
    // No partitioned output: the run's selection of the upstream domain.
    assert_eq!(
        code(w.map(
            &Mapping::Whole,
            None,
            Some("customer"),
            &Extent::default(),
            &[],
            PORT_SLICES
        )),
        Code::MappingUnresolved
    );
    w.selections = Selections::new().with("customer", Selection::keys(["globex", "acme"]));
    let slices = w
        .map(
            &Mapping::Whole,
            None,
            Some("customer"),
            &Extent::default(),
            &[],
            PORT_SLICES,
        )
        .unwrap();
    assert_eq!(slices.len(), 2);
    assert_eq!(
        code(w.map(
            &Mapping::Whole,
            None,
            Some("customer"),
            &Extent::default(),
            &[],
            1
        )),
        Code::SelectionTooLarge
    );
    assert_eq!(
        code(validate(
            &w.domains,
            &Mapping::Whole,
            Some("day"),
            Some("day")
        )),
        Code::MappingIncompatible
    );
    assert_eq!(
        code(validate(&w.domains, &Mapping::Identity, Some("day"), None)),
        Code::MappingIncompatible
    );
    assert_eq!(
        code(validate(&w.domains, &Mapping::Identity, None, Some("day"))),
        Code::MappingIncompatible
    );
}

#[test]
fn unresolved_and_unknown_are_diagnostics_not_empty_results() {
    let w = World::new();
    assert_eq!(
        code(infer(&w.domains, Some("region"), Some("customer"))),
        Code::MappingUnresolved
    );
    assert_eq!(
        code(infer(&w.domains, Some("day"), Some("nowhere"))),
        Code::DomainUnknown
    );
    assert_eq!(
        code(validate(
            &w.domains,
            &Mapping::Identity,
            Some("nowhere"),
            Some("day")
        )),
        Code::DomainUnknown
    );
    let mut d = domains();
    assert_eq!(
        d.insert(
            "bad",
            Domain::Multi(MultiDomain {
                dimensions: vec![("a".into(), "day".into()), ("b".into(), "nowhere".into())]
            })
        )
        .unwrap_err()
        .code,
        Code::DomainUnknown
    );
    for multi in [
        vec![("a".to_owned(), "day".to_owned())],
        vec![
            ("a".to_owned(), "day".to_owned()),
            ("a".to_owned(), "region".to_owned()),
        ],
        vec![
            ("a".to_owned(), "day".to_owned()),
            ("b".to_owned(), "sales".to_owned()),
        ],
    ] {
        assert_eq!(
            d.insert("bad", Domain::Multi(MultiDomain { dimensions: multi }))
                .unwrap_err()
                .code,
            Code::DomainInvalid
        );
    }
    assert_eq!(
        StaticDomain::new(keys(&["a", "a"])).unwrap_err().code,
        Code::DomainInvalid
    );
    assert_eq!(
        StaticDomain::new(Vec::new()).unwrap_err().code,
        Code::DomainInvalid
    );
    assert_eq!(
        d.insert("bad name", Domain::Dynamic).unwrap_err().code,
        Code::DomainInvalid
    );
    // A key past the horizon while mapping is refused.
    assert_eq!(
        code(w.map(
            &Mapping::window(0, 1),
            Some("day"),
            Some("hour"),
            &Extent::default(),
            &["2025-03-01"],
            PORT_SLICES
        )),
        Code::Horizon
    );
    assert_eq!(
        code(w.map(
            &Mapping::Identity,
            Some("day"),
            Some("day"),
            &Extent::default(),
            &["2024-11-31"],
            PORT_SLICES
        )),
        Code::KeyInvalid
    );
}

#[test]
fn the_cycle_check_accepts_only_edges_wholly_before() {
    let w = World::new();
    let d = &w.domains;
    // Onto the task's own asset: window(offset=-1) is accepted, identity
    // is refused.
    assert!(lies_before(d, &Mapping::window(-1, 1), "day", "day"));
    let own = |lies_before| {
        check_cycles(&[AssetEdge {
            upstream: "sales:daily",
            downstream: "sales:daily",
            lies_before,
        }])
    };
    own(lies_before(d, &Mapping::window(-1, 1), "day", "day")).unwrap();
    let refused = own(lies_before(d, &Mapping::Identity, "day", "day")).unwrap_err();
    assert_eq!(refused.code, Code::Cycle);
    assert!(
        refused.message.contains("sales:daily -> sales:daily"),
        "{}",
        refused.message
    );
    // Not wholly before: offset 0, a widened window still reaching the
    // key, or a coarser upstream window that straddles the boundary.
    assert!(!lies_before(d, &Mapping::window(0, 1), "day", "day"));
    assert!(!lies_before(d, &Mapping::window(-1, 1), "day", "month"));
    assert!(!lies_before(d, &Mapping::window(-1, 1), "day", "day-utc"));
    assert!(!lies_before(d, &Mapping::All, "day", "day"));
    // Finer aligned upstream windows lie before.
    assert!(lies_before(d, &Mapping::window(-1, 1), "day", "hour"));
    assert!(lies_before(d, &Mapping::window(-1, 1), "month", "day"));
    // A multi map with a dimension wholly before.
    let previous = Mapping::Multi {
        dimensions: [
            (
                "date".to_owned(),
                DimensionSource::Match {
                    from: "date".into(),
                    mapping: Box::new(Mapping::window(-1, 1)),
                },
            ),
            (
                "region".to_owned(),
                DimensionSource::Match {
                    from: "region".into(),
                    mapping: Box::new(Mapping::Identity),
                },
            ),
        ]
        .into(),
    };
    assert!(lies_before(d, &previous, "sales", "sales"));
    // Through two assets.
    let edge = |upstream, downstream, lies_before| AssetEdge {
        upstream,
        downstream,
        lies_before,
    };
    check_cycles(&[edge("a", "b", false), edge("b", "a", true)]).unwrap();
    let error = check_cycles(&[
        edge("x", "a", false),
        edge("b", "c", false),
        edge("a", "b", false),
        edge("c", "a", false),
    ])
    .unwrap_err();
    assert_eq!(error.code, Code::Cycle);
    assert!(
        error.message.contains("a -> b -> c -> a"),
        "{}",
        error.message
    );
    check_cycles(&[
        edge("a", "b", false),
        edge("b", "c", false),
        edge("a", "c", false),
    ])
    .unwrap();
}

#[test]
fn conflicting_bindings_name_both_sources() {
    let daily = Extent::default();
    let later = Extent {
        start_s: Some(at("2024-01-01T05:00:00Z")),
        ..Extent::default()
    };
    let bind = |asset, domain, extent, source| Binding {
        asset,
        domain,
        extent,
        source,
    };
    let diagnostics = check_bindings(&[
        bind("sales:daily", "day", &daily, "flows/a.py:3"),
        bind("sales:daily", "day", &daily, "flows/b.py:9"),
        bind("sales:daily", "hour", &daily, "flows/c.py:4"),
        bind("sales:daily", "day", &later, "flows/d.py:1"),
        bind("other", "hour", &daily, "flows/c.py:5"),
    ]);
    assert_eq!(diagnostics.len(), 2);
    assert!(
        diagnostics
            .iter()
            .all(|d| d.code == Code::AssetPartitionConflict)
    );
    assert!(diagnostics[0].message.contains("flows/a.py:3"));
    assert!(diagnostics[0].message.contains("flows/c.py:4"));
    assert!(diagnostics[1].message.contains("different extent"));
}

#[test]
fn mapping_documents_round_trip() {
    let mapping: Mapping = serde_json::from_str(r#"{"kind":"window","offset":-1}"#).unwrap();
    assert_eq!(mapping, Mapping::window(-1, 1));
    for mapping in [
        Mapping::Identity,
        Mapping::window(-2, 3),
        Mapping::All,
        Mapping::Latest { n: 3 },
        Mapping::Whole,
        Mapping::Static {
            relation: [("us".to_owned(), keys(&["a"]))].into(),
        },
        Mapping::Multi {
            dimensions: [("region".to_owned(), DimensionSource::All)].into(),
        },
    ] {
        let text = serde_json::to_string(&mapping).unwrap();
        assert_eq!(
            serde_json::from_str::<Mapping>(&text).unwrap(),
            mapping,
            "{text}"
        );
    }
    assert!(serde_json::from_str::<Mapping>(r#"{"kind":"window","offset":-1,"x":1}"#).is_err());
    assert!(serde_json::from_str::<Mapping>(r#"{"kind":"nearest"}"#).is_err());
}

#[test]
fn order_keys_follow_time_and_ordinals() {
    let w = World::new();
    let order = |domain, key| w.domains.order_key(domain, key, &w.members).unwrap();
    assert_eq!(order("day", "2024-11-03"), Some(at("2024-11-03T04:00:00Z")));
    assert_eq!(order("region", "apac"), Some(2));
    assert_eq!(order("customer", "globex"), Some(3));
    assert_eq!(order("customer", "initech"), None);
    assert_eq!(order("sales", "2024-11-03|us"), Some(0));
}
