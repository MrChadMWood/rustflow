//! Run selections (PT-02): parsing `context.partitions`, canonical JSON,
//! validation, and lazy paging bounds.

use flow_core::{
    slices::{
        Code, Domain, Domains, Error, Extent, Grain, Members, Membership, MultiDomain, Page,
        Pinned, Selection, Selections, SliceState, StaticDomain, TimeDomain, TimeSpec, page,
    },
    tick::{Offsets, parse_rfc3339},
};
use serde_json::json;
use std::cell::{Cell, RefCell};

fn at(text: &str) -> i64 {
    parse_rfc3339(text).unwrap()
}

fn domains() -> Domains {
    let new_york = Offsets::table(vec![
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
    .unwrap();
    let mut d = Domains::new();
    d.insert(
        "day",
        Domain::Time(
            TimeDomain::new(
                TimeSpec::new(Grain::Day, "America/New_York"),
                new_york.clone(),
            )
            .unwrap(),
        ),
    )
    .unwrap();
    d.insert(
        "hour",
        Domain::Time(
            TimeDomain::new(TimeSpec::new(Grain::Hour, "America/New_York"), new_york).unwrap(),
        ),
    )
    .unwrap();
    d.insert(
        "utc-hour",
        Domain::Time(TimeDomain::new(TimeSpec::new(Grain::Hour, "UTC"), Offsets::Fixed).unwrap()),
    )
    .unwrap();
    d.insert(
        "region",
        Domain::Static(StaticDomain::new(vec!["us".into(), "eu".into(), "apac".into()]).unwrap()),
    )
    .unwrap();
    d.insert("customer", Domain::Dynamic).unwrap();
    d.insert(
        "sales",
        Domain::Multi(MultiDomain {
            dimensions: vec![
                ("region".into(), "region".into()),
                ("date".into(), "day".into()),
            ],
        }),
    )
    .unwrap();
    d
}

fn code<T: std::fmt::Debug>(result: Result<T, Error>) -> Code {
    result.unwrap_err().code().expect("a diagnostic")
}

#[test]
fn selections_parse_into_canonical_json() {
    let value = json!({
        "day": {"range": ["2024-11-01", "2024-11-30"]},
        "customer": {"keys": ["globex", "acme", "globex"]},
        "region": "all",
    });
    let selections = Selections::parse(&value).unwrap();
    assert_eq!(
        selections.get("customer"),
        Some(&Selection::Keys(vec!["acme".into(), "globex".into()]))
    );
    assert_eq!(
        selections.to_json(),
        json!({
            "customer": {"keys": ["acme", "globex"]},
            "day": {"range": ["2024-11-01", "2024-11-30"]},
            "region": "all",
        })
    );
    assert_eq!(
        serde_json::to_string(&selections.to_json()).unwrap(),
        r#"{"customer":{"keys":["acme","globex"]},"day":{"range":["2024-11-01","2024-11-30"]},"region":"all"}"#
    );
    assert_eq!(
        Selections::parse(&selections.to_json()).unwrap(),
        selections
    );
    selections.validate(&domains()).unwrap();
    assert!(Selections::parse(&json!({})).unwrap().is_empty());
    for bad in [
        json!([]),
        json!("all"),
        json!({"bad name": "all"}),
        json!({"day": "some"}),
        json!({"day": {"keys": []}}),
        json!({"day": {"keys": [1]}}),
        json!({"day": {"keys": ["a b"]}}),
        json!({"day": {"keys": "2024-11-01"}}),
        json!({"day": {"range": ["2024-11-01"]}}),
        json!({"day": {"range": ["a", "b", "c"]}}),
        json!({"day": {"keys": ["a"], "range": ["a", "b"]}}),
        json!({"day": {"first": "a"}}),
        json!({"day": null}),
    ] {
        assert_eq!(
            code(Selections::parse(&bad)),
            Code::SelectionInvalid,
            "{bad}"
        );
    }
}

#[test]
fn selections_validate_against_domains() {
    let d = domains();
    let check = |value| Selections::parse(&value).unwrap().validate(&d);
    assert_eq!(code(check(json!({"planet": "all"}))), Code::DomainUnknown);
    assert_eq!(
        code(check(json!({"day": {"keys": ["2024-11"]}}))),
        Code::KeyInvalid
    );
    assert_eq!(
        code(check(json!({"region": {"keys": ["mars"]}}))),
        Code::KeyInvalid
    );
    assert_eq!(
        code(check(json!({"hour": {"keys": ["2024-11-03T05:30Z"]}}))),
        Code::KeyInvalid
    );
    assert_eq!(
        code(check(json!({"day": {"keys": ["2030-01-01"]}}))),
        Code::Horizon
    );
    // A textual range needs an ordered key space.
    for unordered in [
        json!({"region": {"range": ["us", "apac"]}}),
        json!({"customer": {"range": ["a", "b"]}}),
        json!({"day": {"range": ["2024-11-30", "2024-11-01"]}}),
        json!({"sales": {"range": ["us|2024-11-01", "eu|2024-11-03"]}}),
        json!({"sales": {"range": ["us|2024-11-01", "eu|2024-11-01"]}}),
    ] {
        assert_eq!(
            code(check(unordered.clone())),
            Code::RangeUnordered,
            "{unordered}"
        );
    }
    // A multi range along its one varying time dimension is ordered.
    check(json!({"sales": {"range": ["us|2024-11-01", "us|2024-11-05"]}})).unwrap();
    check(json!({"sales": {"keys": ["us|2024-11-01", "eu|2024-11-02"]}})).unwrap();
    assert_eq!(
        code(check(json!({"sales": {"keys": ["us"]}}))),
        Code::KeyInvalid
    );
}

/// Records each membership read so paging bounds can be checked.
struct Counting {
    inner: Members,
    reads: Cell<usize>,
    largest: Cell<usize>,
    fail: bool,
}

impl Membership for Counting {
    fn ordinal(&self, domain: &str, key: &str) -> Result<Option<i64>, String> {
        self.reads.set(self.reads.get() + 1);
        if self.fail {
            return Err("store unavailable".into());
        }
        self.inner.ordinal(domain, key)
    }

    fn after(
        &self,
        domain: &str,
        after: Option<i64>,
        limit: usize,
    ) -> Result<Vec<(String, i64)>, String> {
        self.reads.set(self.reads.get() + 1);
        self.largest.set(self.largest.get().max(limit));
        if self.fail {
            return Err("store unavailable".into());
        }
        self.inner.after(domain, after, limit)
    }

    fn last(&self, domain: &str, count: usize) -> Result<Vec<(String, i64)>, String> {
        self.reads.set(self.reads.get() + 1);
        self.inner.last(domain, count)
    }
}

fn customers(count: i64) -> Counting {
    let names: Vec<String> = (0..count).map(|n| format!("c{n:06}")).collect();
    let rows: Vec<(&str, i64)> = names
        .iter()
        .enumerate()
        .map(|(n, name)| (name.as_str(), n as i64 * 2))
        .collect();
    Counting {
        inner: Members::new().with("customer", &rows),
        reads: Cell::new(0),
        largest: Cell::new(0),
        fail: false,
    }
}

fn all_pages(
    d: &Domains,
    domain: &str,
    selection: &Selection,
    extent: &Extent,
    pinned: &Pinned<'_>,
    limit: usize,
) -> Vec<Page> {
    let mut pages = Vec::new();
    let mut after: Option<String> = None;
    loop {
        let page = page(
            d,
            domain,
            selection,
            extent,
            pinned,
            after.as_deref(),
            limit,
        )
        .unwrap();
        assert!(page.slices.len() <= limit);
        after = page.next.clone();
        pages.push(page);
        if after.is_none() {
            return pages;
        }
    }
}

#[test]
fn paging_a_huge_range_costs_one_page() {
    let d = domains();
    let members = Members::new();
    let selections = Selections::new();
    let pinned = Pinned {
        cut_s: i64::MAX,
        membership: &members,
        selections: &selections,
    };
    // About 87 million hours: only one page is computed.
    let range = Selection::range("0001-01-01T00:00Z", "9999-12-31T23:00Z");
    let first = page(&d, "utc-hour", &range, &Extent::default(), &pinned, None, 3).unwrap();
    let keys: Vec<&str> = first.slices.iter().map(|s| s.key.as_str()).collect();
    assert_eq!(
        keys,
        [
            "0001-01-01T00:00Z",
            "0001-01-01T01:00Z",
            "0001-01-01T02:00Z"
        ]
    );
    assert_eq!(first.next.as_deref(), Some("0001-01-01T02:00Z"));
    let second = page(
        &d,
        "utc-hour",
        &range,
        &Extent::default(),
        &pinned,
        first.next.as_deref(),
        2,
    )
    .unwrap();
    assert_eq!(second.slices[0].key, "0001-01-01T03:00Z");
    // A cursor near the end pages to the last key and stops.
    let tail = page(
        &d,
        "utc-hour",
        &range,
        &Extent::default(),
        &pinned,
        Some("9999-12-31T21:00Z"),
        5,
    )
    .unwrap();
    let keys: Vec<&str> = tail.slices.iter().map(|s| s.key.as_str()).collect();
    assert_eq!(keys, ["9999-12-31T22:00Z", "9999-12-31T23:00Z"]);
    assert_eq!(tail.next, None);
    // all over fixed UTC needs a start; with one it pages from there.
    assert_eq!(
        code(page(
            &d,
            "utc-hour",
            &Selection::All,
            &Extent::default(),
            &pinned,
            None,
            3
        )),
        Code::SelectionUnbounded
    );
    let since = Extent {
        start_s: Some(at("2024-01-01T00:00:00Z")),
        ..Extent::default()
    };
    let all = page(&d, "utc-hour", &Selection::All, &since, &pinned, None, 2).unwrap();
    assert_eq!(all.next.as_deref(), Some("2024-01-01T01:00Z"));
    // all over multi would enumerate the product: refused.
    assert_eq!(
        code(page(
            &d,
            "sales",
            &Selection::All,
            &Extent::default(),
            &pinned,
            None,
            3
        )),
        Code::SelectionUnbounded
    );
}

#[test]
fn paging_dynamic_members_reads_one_bounded_page() {
    let d = domains();
    let members = customers(100_000);
    let selections = Selections::new();
    let pinned = Pinned {
        cut_s: 0,
        membership: &members,
        selections: &selections,
    };
    let first = page(
        &d,
        "customer",
        &Selection::All,
        &Extent::default(),
        &pinned,
        None,
        10,
    )
    .unwrap();
    assert_eq!(first.slices.len(), 10);
    assert_eq!(first.next.as_deref(), Some("c000009"));
    assert_eq!(members.reads.get(), 1);
    assert_eq!(members.largest.get(), 11);
    let second = page(
        &d,
        "customer",
        &Selection::All,
        &Extent::default(),
        &pinned,
        first.next.as_deref(),
        10,
    )
    .unwrap();
    assert_eq!(second.slices[0].key, "c000010");
    // One ordinal lookup for the cursor, one page read.
    assert_eq!(members.reads.get(), 3);
    assert!(members.largest.get() <= 11);
    // Excluded members are skipped without reading past the page.
    let extent = Extent {
        exclude: ["c000001".to_owned()].into(),
        ..Extent::default()
    };
    let excluded = page(&d, "customer", &Selection::All, &extent, &pinned, None, 3).unwrap();
    let keys: Vec<&str> = excluded.slices.iter().map(|s| s.key.as_str()).collect();
    assert_eq!(keys, ["c000000", "c000002", "c000003"]);
    // A store failure is passed through, not turned into a diagnostic.
    let failing = Counting {
        fail: true,
        ..customers(1)
    };
    let pinned = Pinned {
        cut_s: 0,
        membership: &failing,
        selections: &selections,
    };
    assert_eq!(
        page(
            &d,
            "customer",
            &Selection::All,
            &Extent::default(),
            &pinned,
            None,
            3
        ),
        Err(Error::Membership("store unavailable".into()))
    );
}

#[test]
fn following_cursors_visits_every_slice_once() {
    let d = domains();
    let members = Members::new().with("customer", &[("acme", 1), ("globex", 2)]);
    let selections = Selections::new();
    let pinned = Pinned {
        cut_s: at("2024-12-01T00:00:00Z"),
        membership: &members,
        selections: &selections,
    };
    // Hours of the fold day, in pages of 4.
    let range = Selection::range("2024-11-03T04:00Z", "2024-11-04T04:00Z");
    let pages = all_pages(&d, "hour", &range, &Extent::default(), &pinned, 4);
    let keys: Vec<String> = pages
        .iter()
        .flat_map(|p| p.slices.iter().map(|s| s.key.clone()))
        .collect();
    assert_eq!(keys.len(), 25);
    assert_eq!(pages.len(), 7);
    let mut sorted = keys.clone();
    sorted.sort();
    sorted.dedup();
    assert_eq!(sorted, keys);
    // Keys: byte order, with states; cursor resumes after the last key.
    let selected = Selection::keys(["globex", "initech", "acme"]);
    let pages = all_pages(&d, "customer", &selected, &Extent::default(), &pinned, 2);
    let got: Vec<(String, SliceState)> = pages
        .iter()
        .flat_map(|p| p.slices.iter().map(|s| (s.key.clone(), s.state)))
        .collect();
    assert_eq!(
        got,
        [
            ("acme".to_owned(), SliceState::Required),
            ("globex".to_owned(), SliceState::Required),
            ("initech".to_owned(), SliceState::Nonexistent),
        ]
    );
    // Static all in definition order.
    let pages = all_pages(
        &d,
        "region",
        &Selection::All,
        &Extent::default(),
        &pinned,
        2,
    );
    let keys: Vec<&str> = pages
        .iter()
        .flat_map(|p| p.slices.iter().map(|s| s.key.as_str()))
        .collect();
    assert_eq!(keys, ["us", "eu", "apac"]);
    // A multi range varies only its time dimension.
    let range = Selection::range("us|2024-11-29", "us|2024-12-02");
    let pages = all_pages(&d, "sales", &range, &Extent::default(), &pinned, 3);
    let got: Vec<(String, SliceState)> = pages
        .iter()
        .flat_map(|p| p.slices.iter().map(|s| (s.key.clone(), s.state)))
        .collect();
    assert_eq!(
        got,
        [
            ("us|2024-11-29".to_owned(), SliceState::Required),
            ("us|2024-11-30".to_owned(), SliceState::Nonexistent),
            ("us|2024-12-01".to_owned(), SliceState::Nonexistent),
            ("us|2024-12-02".to_owned(), SliceState::Nonexistent),
        ]
    );
    assert_eq!(
        code(page(
            &d,
            "sales",
            &range,
            &Extent::default(),
            &pinned,
            Some("eu|2024-11-30"),
            3
        )),
        Code::SelectionInvalid
    );
    // Time all: from the extent start through the last closed day.
    let since = Extent {
        start_s: Some(at("2024-11-27T05:00:00Z")),
        ..Extent::default()
    };
    let pages = all_pages(&d, "day", &Selection::All, &since, &pinned, 2);
    let keys: Vec<&str> = pages
        .iter()
        .flat_map(|p| p.slices.iter().map(|s| s.key.as_str()))
        .collect();
    assert_eq!(keys, ["2024-11-27", "2024-11-28", "2024-11-29"]);
}

#[test]
fn paging_never_iterates_a_multi_product() {
    // A multi selection pages only its keys; membership is consulted only
    // for those keys' dimensions.
    let d = domains();
    let reads = RefCell::new(Vec::new());
    struct Spy<'a>(&'a RefCell<Vec<String>>);
    impl Membership for Spy<'_> {
        fn ordinal(&self, domain: &str, key: &str) -> Result<Option<i64>, String> {
            self.0.borrow_mut().push(format!("{domain}:{key}"));
            Ok(Some(1))
        }
        fn after(&self, _: &str, _: Option<i64>, _: usize) -> Result<Vec<(String, i64)>, String> {
            panic!("a multi selection must not list members")
        }
        fn last(&self, _: &str, _: usize) -> Result<Vec<(String, i64)>, String> {
            panic!("a multi selection must not list members")
        }
    }
    let spy = Spy(&reads);
    let selections = Selections::new();
    let pinned = Pinned {
        cut_s: at("2024-12-01T00:00:00Z"),
        membership: &spy,
        selections: &selections,
    };
    let selected = Selection::keys(["us|2024-11-01", "eu|2024-11-02"]);
    let one = page(
        &d,
        "sales",
        &selected,
        &Extent::default(),
        &pinned,
        None,
        10,
    )
    .unwrap();
    assert_eq!(one.slices.len(), 2);
    assert!(one.slices.iter().all(|s| s.state == SliceState::Required));
    // Static and time dimensions need no membership reads.
    assert!(reads.borrow().is_empty());
}
